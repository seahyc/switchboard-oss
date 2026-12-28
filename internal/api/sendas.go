package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Sending as an account (design §7). A bot sends as its own accounts, never as
// the user:
//
//	POST /accounts/<account>/send   {chat_id, text, plain?, card?, reply_to?, in_thread?, key?}
//	POST /accounts/<account>/edit   {message_id, text}
//	POST /accounts/<account>/react  {chat_id?, message_id, emoji}
//	POST /accounts/<account>/file   multipart: chat_id, reply_to?, in_thread?, key?, file
//
// and, for a bot account, what replaced the /bot/* endpoints:
//
//	GET  /accounts/<account>/inbox?after=<seq>&limit=<n>  messages people addressed to the bot
//	GET  /accounts/<account>/identity                     the bot's id and name
//	GET  /accounts/<account>/doc?url=<link>&chat=<chat>   a document link's text, read as the bot
//	POST /accounts/<account>/request {message_id, decision, at?, sig?}   the owner's decision on a request
//	POST /accounts/<account>/task    {task_guid, op, …}   a write on a task given to the bot
//	POST /accounts/<account>/send    with ack_for: the one short acknowledgement of a request
//
// <account> is an account id as GET /accounts and the feed name it
// ("lark:ou_…"). A subscriber credential may call these only for accounts its
// send_as lists; the administrator credential for any. The daemon then allows
// only an account a bot may send as (a bot account, or one that is not the
// user's own) and applies that account's recipient allow list and caps. Who a
// bot may write to is judged from the bot account's own sightings in the
// archive (who wrote to it, where, how recently).

// SendAsBackend is what the /accounts/<account>/… actions need.
type SendAsBackend interface {
	SendAs(ctx context.Context, account string, req connectors.BotSendRequest) (connectors.BotSent, error)
	EditAs(ctx context.Context, account string, req connectors.BotEditRequest) error
	ReactAs(ctx context.Context, account, chatID, msgID, emoji string) error
	SendFileAs(ctx context.Context, account string, req connectors.BotFileRequest) (connectors.BotSent, error)
}

// AccountBotBackend is what a bot account's inbox, identity, requests and
// tasks need (GET /accounts/<account>/inbox|identity, POST …/request|task).
type AccountBotBackend interface {
	InboxAs(ctx context.Context, account string, after int64, limit int) (BotInboxResult, error)
	IdentityAs(ctx context.Context, account string) (connectors.BotIdentity, error)
	DecideAs(ctx context.Context, account, msgID, decision string, proof BotDecisionProof) (time.Time, error)
	TaskAs(ctx context.Context, account string, req connectors.BotTaskRequest) (connectors.BotTaskResult, error)
}

// sendAsActions are the POST actions under /accounts/<account>/.
var sendAsActions = []string{"send", "edit", "react", "file", "request", "task"}

// AccountDocBackend is GET /accounts/<account>/doc: a Lark document linked in
// a chat, read as the account's bot. A bot may read only what its app can
// open, and the daemon checks the link was in that chat.
type AccountDocBackend interface {
	DocAs(ctx context.Context, account, url, chat string) (BotDocResult, error)
}

// accountReads are the GET actions under /accounts/<account>/.
var accountReads = []string{"inbox", "identity", "doc"}

// sendAsPath names the account and action of a request that acts as, or
// reads as, an account.
func sendAsPath(r *http.Request) (account, action string, ok bool) {
	actions := sendAsActions
	switch r.Method {
	case http.MethodPost:
	case http.MethodGet:
		actions = accountReads
	default:
		return "", "", false
	}
	rest, found := strings.CutPrefix(r.URL.Path, "/accounts/")
	if !found {
		return "", "", false
	}
	i := strings.LastIndexByte(rest, '/')
	if i <= 0 {
		return "", "", false
	}
	account, action = rest[:i], rest[i+1:]
	if strings.Contains(account, "/") || !slices.Contains(actions, action) {
		return "", "", false
	}
	return account, action, true
}

type sendAsKey struct{}

// withSendAs records the accounts the caller may send as (nil: any).
func withSendAs(ctx context.Context, accounts []string) context.Context {
	return context.WithValue(ctx, sendAsKey{}, accounts)
}

// maySendAs reports whether the request's caller may send as account.
func maySendAs(r *http.Request, account string) bool {
	v := r.Context().Value(sendAsKey{})
	if v == nil {
		return principalOf(r).Name != RoleRead // admin, or an in-process caller
	}
	return slices.Contains(v.([]string), account)
}

func (s *Server) sendAsRoutes() {
	for _, action := range sendAsActions {
		s.mux.HandleFunc("POST /accounts/{account}/"+action, s.handleSendAs)
	}
	for _, action := range accountReads {
		s.mux.HandleFunc("GET /accounts/{account}/"+action, s.handleSendAs)
	}
}

func (s *Server) handleSendAs(w http.ResponseWriter, r *http.Request) {
	be, ok := s.be.(SendAsBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("sending as an account is not supported by this daemon"))
		return
	}
	account, action, ok := sendAsPath(r)
	if !ok || account != r.PathValue("account") {
		writeErr(w, http.StatusNotFound, errors.New("unknown action"))
		return
	}
	if !maySendAs(r, account) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("this credential may not send as %s (send_as)", account))
		return
	}
	ctx := r.Context()
	switch action {
	case "send":
		var body BotSendBody
		if err := decodeJSON(r, &body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		switch {
		case strings.TrimSpace(body.ChatID) == "" || strings.TrimSpace(body.Text) == "":
			writeErr(w, http.StatusBadRequest, errors.New("chat_id and text required"))
			return
		case len(body.Text) > maxBotText:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("text longer than %d bytes; split it", maxBotText))
			return
		case body.InThread && body.ReplyTo == "":
			writeErr(w, http.StatusBadRequest, errors.New("in_thread needs reply_to"))
			return
		case (len(body.Buttons) > 0 || body.Title != "") && !body.Card:
			writeErr(w, http.StatusBadRequest, errors.New("buttons and title need card"))
			return
		case len(body.Title) > maxBotTitle:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("title longer than %d bytes", maxBotTitle))
			return
		case len(body.Buttons) > maxBotButtons:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("at most %d buttons", maxBotButtons))
			return
		}
		if err := checkBotInput(body.Input, len(body.Buttons)); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		sent, err := be.SendAs(ctx, account, connectors.BotSendRequest{
			ChatID: body.ChatID, Text: body.Text, Plain: body.Plain, Card: body.Card, ReplyTo: body.ReplyTo, InThread: body.InThread, Key: body.Key,
			AckFor: body.AckFor, Title: body.Title, Buttons: body.Buttons, Input: body.Input, By: principalOf(r).WakeTarget,
		})
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, sent)
	case "edit":
		var body BotEditBody
		if err := decodeJSON(r, &body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if body.MessageID == "" || strings.TrimSpace(body.Text) == "" || len(body.Text) > maxBotText {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("message_id and text (at most %d bytes) required", maxBotText))
			return
		}
		if len(body.Title) > maxBotTitle || len(body.Buttons) > maxBotButtons {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("title at most %d bytes, at most %d buttons", maxBotTitle, maxBotButtons))
			return
		}
		if err := checkBotInput(body.Input, len(body.Buttons)); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := be.EditAs(ctx, account, connectors.BotEditRequest{
			MessageID: body.MessageID, Text: body.Text, Title: body.Title, Buttons: body.Buttons, Input: body.Input,
		}); err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, OKResult{OK: true})
	case "react":
		var body BotReactBody
		if err := decodeJSON(r, &body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if body.MessageID == "" || body.Emoji == "" {
			writeErr(w, http.StatusBadRequest, errors.New("message_id and emoji required"))
			return
		}
		if err := be.ReactAs(ctx, account, body.ChatID, body.MessageID, body.Emoji); err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, OKResult{OK: true})
	case "file":
		req, err := botFileRequest(r)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		req.By = principalOf(r).WakeTarget
		sent, err := be.SendFileAs(ctx, account, req)
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, sent)
	case "doc":
		be, ok := s.be.(AccountDocBackend)
		if !ok {
			writeErr(w, http.StatusNotImplemented, errors.New("reading documents as a bot account is not supported by this daemon"))
			return
		}
		q := r.URL.Query()
		url, chat := strings.TrimSpace(q.Get("url")), strings.TrimSpace(q.Get("chat"))
		if url == "" || chat == "" {
			writeErr(w, http.StatusBadRequest, errors.New("url and chat required"))
			return
		}
		doc, err := be.DocAs(ctx, account, url, chat)
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, doc)
	case "inbox", "identity", "request", "task":
		s.handleAccountBot(w, r, account, action)
	}
}

// handleAccountBot serves a bot account's inbox, identity, requests and tasks.
func (s *Server) handleAccountBot(w http.ResponseWriter, r *http.Request, account, action string) {
	be, ok := s.be.(AccountBotBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("bot accounts are not supported by this daemon"))
		return
	}
	ctx := r.Context()
	switch action {
	case "inbox":
		q := r.URL.Query()
		after := int64(-1)
		if v := q.Get("after"); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				writeErr(w, http.StatusBadRequest, fmt.Errorf("after: %w", err))
				return
			}
			after = n
		}
		res, err := be.InboxAs(ctx, account, after, parseInt(q.Get("limit"), 50))
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, res)
	case "identity":
		id, err := be.IdentityAs(ctx, account)
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, id)
	case "request":
		var body BotRequestBody
		if err := decodeJSON(r, &body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		decision := ""
		switch body.Decision {
		case "approve":
			decision = store.BotRequestApproved
		case "reject":
			decision = store.BotRequestRejected
		}
		if strings.TrimSpace(body.MessageID) == "" || decision == "" {
			writeErr(w, http.StatusBadRequest, errors.New(`message_id and decision ("approve" or "reject") required`))
			return
		}
		until, err := be.DecideAs(ctx, account, body.MessageID, decision, BotDecisionProof{At: body.At, Sig: body.Sig})
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		res := BotRequestResult{OK: true}
		if !until.IsZero() {
			res.OpenUntil = until.UTC().Format(time.RFC3339)
		}
		writeJSON(w, res)
	case "task":
		var body connectors.BotTaskRequest
		if err := decodeJSON(r, &body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if body.TaskGUID == "" || body.Op == "" {
			writeErr(w, http.StatusBadRequest, errors.New("task_guid and op required"))
			return
		}
		res, err := be.TaskAs(ctx, account, body)
		if err != nil {
			writeErr(w, botStatus(err), err)
			return
		}
		writeJSON(w, struct {
			OK bool `json:"ok"`
			connectors.BotTaskResult
		}{true, res})
	}
}

// botFileRequest reads a multipart file send.
func botFileRequest(r *http.Request) (connectors.BotFileRequest, error) {
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		return connectors.BotFileRequest{}, fmt.Errorf("multipart form: %w", err)
	}
	defer func() { _ = r.MultipartForm.RemoveAll() }()
	file, header, err := r.FormFile("file")
	if err != nil {
		return connectors.BotFileRequest{}, fmt.Errorf("file: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxBotFile+1))
	if err != nil {
		return connectors.BotFileRequest{}, fmt.Errorf("file: %w", err)
	}
	req := connectors.BotFileRequest{
		ChatID:   r.FormValue("chat_id"),
		ReplyTo:  r.FormValue("reply_to"),
		InThread: r.FormValue("in_thread") == "true" || r.FormValue("in_thread") == "1",
		Key:      r.FormValue("key"),
		Name:     filepath.Base(header.Filename),
		Data:     data,
	}
	switch {
	case strings.TrimSpace(req.ChatID) == "":
		return req, errors.New("chat_id required")
	case len(data) == 0 || len(data) > MaxBotFile:
		return req, fmt.Errorf("file empty or larger than %d bytes", MaxBotFile)
	case req.Name == "" || req.Name == "." || req.Name == "/":
		return req, errors.New("file name required")
	case req.InThread && req.ReplyTo == "":
		return req, errors.New("in_thread needs reply_to")
	}
	return req, nil
}
