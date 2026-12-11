package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Bot endpoints let an agent answer people as a connector's own bot (the Lark
// app's bot), never as the user:
//
//	GET  /bot/inbox?platform=lark&after=<seq>&limit=<n>  messages people addressed to the bot
//	GET  /bot/identity?platform=lark                     the bot's id and name
//	POST /bot/send   {chat_id, text, plain?, reply_to?, in_thread?, key?}
//	POST /bot/edit   {message_id, text}   replaces the Markdown of a card the bot sent
//	POST /bot/react  {message_id, emoji}
//	POST /bot/file   multipart: chat_id, reply_to?, in_thread?, key?, file (its filename is the name shown)
//	POST /bot/request {message_id, decision: "approve"|"reject"}   the owner's decision on a request
//
// The bot credential (-bot-token-file) may call only these and /capabilities.

// BotBackend is what the bot endpoints need from the daemon. A backend without
// it answers 501.
type BotBackend interface {
	BotInbox(ctx context.Context, platform string, after int64, limit int) (BotInboxResult, error)
	BotSend(ctx context.Context, req connectors.BotSendRequest) (connectors.BotSent, error)
	BotEdit(ctx context.Context, msgID, text string) error
	BotReact(ctx context.Context, msgID, emoji string) error
	BotIdentity(ctx context.Context, platform string) (connectors.BotIdentity, error)
}

// BotFileBackend is what POST /bot/file needs. A backend without it answers 501.
type BotFileBackend interface {
	BotSendFile(ctx context.Context, req connectors.BotFileRequest) (connectors.BotSent, error)
}

// BotRequestBackend is what POST /bot/request needs: the owner's decision on a
// request (a bot inbox entry of class needs_approval). It returns how long an
// approval keeps the request open. A backend without it answers 501.
// BotTaskBackend is a daemon whose bots can be given tasks (POST /bot/task).
type BotTaskBackend interface {
	BotTask(ctx context.Context, req connectors.BotTaskRequest) (connectors.BotTaskResult, error)
}

type BotRequestBackend interface {
	BotDecide(ctx context.Context, msgID, decision string, proof BotDecisionProof) (time.Time, error)
}

// BotRequestBody is the POST /bot/request request.
type BotRequestBody struct {
	MessageID string `json:"message_id"`
	Decision  string `json:"decision"`
	// At and Sig: a signer's Ed25519 signature over "switchboard bot
	// request\n<message_id>\napprove\n<at>" (base64), when the daemon takes
	// approvals only with proof (-bot-request-signers). Without them the
	// daemon looks for the owner's own "approve" (-bot-request-owner-chats).
	At  string `json:"at,omitempty"`
	Sig string `json:"sig,omitempty"`
}

// BotDecisionProof is an approval's optional signature (BotRequestBody.At/Sig).
type BotDecisionProof struct {
	At  string
	Sig string
}

// BotRequestResult is the POST /bot/request response.
type BotRequestResult struct {
	OK        bool   `json:"ok"`
	OpenUntil string `json:"open_until,omitempty"`
}

// MaxBotFile is the largest file POST /bot/file takes (Lark's limit for files).
const MaxBotFile = 30 << 20

// BotInboxResult is the GET /bot/inbox response. Items are oldest first;
// LastSeq is the highest seq the inbox holds for the platform. A reader keeps
// the seq of the last item it handled and asks for what comes after it; a new
// reader asks with after=-1 to learn LastSeq without replaying older messages.
type BotInboxResult struct {
	Items   []store.BotInboxEntry `json:"items"`
	LastSeq int64                 `json:"last_seq"`
}

// BotSendBody is the POST /bot/send request.
type BotSendBody struct {
	ChatID   string `json:"chat_id"`
	Text     string `json:"text"`
	Plain    bool   `json:"plain,omitempty"`
	Card     bool   `json:"card,omitempty"`
	ReplyTo  string `json:"reply_to,omitempty"`
	InThread bool   `json:"in_thread,omitempty"`
	Key      string `json:"key,omitempty"`
	// AckFor acknowledges a request (see connectors.BotSendRequest.AckFor).
	AckFor string `json:"ack_for,omitempty"`
}

// BotEditBody is the POST /bot/edit request.
type BotEditBody struct {
	MessageID string `json:"message_id"`
	Text      string `json:"text"`
}

// BotReactBody is the POST /bot/react request. ChatID is optional and only
// names the recipient for the outbound allow list.
type BotReactBody struct {
	ChatID    string `json:"chat_id,omitempty"`
	MessageID string `json:"message_id"`
	Emoji     string `json:"emoji"`
}

const maxBotText = 30000

func (s *Server) botRoutes() {
	s.mux.HandleFunc("GET /bot/inbox", s.handleBotInbox)
	s.mux.HandleFunc("GET /bot/identity", s.handleBotIdentity)
	s.mux.HandleFunc("POST /bot/send", s.handleBotSend)
	s.mux.HandleFunc("POST /bot/edit", s.handleBotEdit)
	s.mux.HandleFunc("POST /bot/react", s.handleBotReact)
	s.mux.HandleFunc("POST /bot/file", s.handleBotFile)
	s.mux.HandleFunc("POST /bot/request", s.handleBotRequest)
	s.mux.HandleFunc("POST /bot/task", s.handleBotTask)
}

// handleBotTask: one write by the bot on a task given to it (a comment, the
// agent status, the step log, an execution's state).
func (s *Server) handleBotTask(w http.ResponseWriter, r *http.Request) {
	tb, ok := s.be.(BotTaskBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("bot tasks are not supported by this daemon"))
		return
	}
	var body connectors.BotTaskRequest
	if err := decodeJSON(r, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.Platform == "" || body.TaskGUID == "" || body.Op == "" {
		writeErr(w, http.StatusBadRequest, errors.New("platform, task_guid and op required"))
		return
	}
	res, err := tb.BotTask(r.Context(), body)
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, struct {
		OK bool `json:"ok"`
		connectors.BotTaskResult
	}{true, res})
}

func (s *Server) handleBotRequest(w http.ResponseWriter, r *http.Request) {
	rb, ok := s.be.(BotRequestBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("bot requests are not supported by this daemon"))
		return
	}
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
	until, err := rb.BotDecide(r.Context(), body.MessageID, decision, BotDecisionProof{At: body.At, Sig: body.Sig})
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	res := BotRequestResult{OK: true}
	if !until.IsZero() {
		res.OpenUntil = until.UTC().Format(time.RFC3339)
	}
	writeJSON(w, res)
}

func (s *Server) bot(w http.ResponseWriter) (BotBackend, bool) {
	bb, ok := s.be.(BotBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("bots are not supported by this daemon"))
	}
	return bb, ok
}

// botStatus maps a backend error: an unknown platform or one without a bot is
// the caller's fault, anything else the platform's.
func botStatus(err error) int {
	if errors.Is(err, connectors.ErrBotNotAllowed) {
		return http.StatusForbidden
	}
	if errors.Is(err, connectors.ErrBotRateLimited) {
		return http.StatusTooManyRequests
	}
	if errors.Is(err, connectors.ErrNoConnector) || errors.Is(err, connectors.ErrNoBot) {
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

func (s *Server) handleBotInbox(w http.ResponseWriter, r *http.Request) {
	bb, ok := s.bot(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	platform := q.Get("platform")
	if platform == "" {
		writeErr(w, http.StatusBadRequest, errors.New("platform required"))
		return
	}
	after := int64(0)
	if v := q.Get("after"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("after: %w", err))
			return
		}
		after = n
	}
	res, err := bb.BotInbox(r.Context(), platform, after, parseInt(q.Get("limit"), 50))
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleBotIdentity(w http.ResponseWriter, r *http.Request) {
	bb, ok := s.bot(w)
	if !ok {
		return
	}
	platform := r.URL.Query().Get("platform")
	if platform == "" {
		writeErr(w, http.StatusBadRequest, errors.New("platform required"))
		return
	}
	id, err := bb.BotIdentity(r.Context(), platform)
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, id)
}

func (s *Server) handleBotSend(w http.ResponseWriter, r *http.Request) {
	bb, ok := s.bot(w)
	if !ok {
		return
	}
	var body BotSendBody
	if err := decodeJSON(r, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	switch {
	case strings.TrimSpace(body.ChatID) == "":
		writeErr(w, http.StatusBadRequest, errors.New("chat_id required"))
		return
	case strings.TrimSpace(body.Text) == "":
		writeErr(w, http.StatusBadRequest, errors.New("text required"))
		return
	case len(body.Text) > maxBotText:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("text longer than %d bytes; split it", maxBotText))
		return
	case body.InThread && body.ReplyTo == "":
		writeErr(w, http.StatusBadRequest, errors.New("in_thread needs reply_to"))
		return
	}
	sent, err := bb.BotSend(r.Context(), connectors.BotSendRequest{
		ChatID: body.ChatID, Text: body.Text, Plain: body.Plain, Card: body.Card, ReplyTo: body.ReplyTo, InThread: body.InThread, Key: body.Key, AckFor: body.AckFor,
	})
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, sent)
}

func (s *Server) handleBotEdit(w http.ResponseWriter, r *http.Request) {
	bb, ok := s.bot(w)
	if !ok {
		return
	}
	var body BotEditBody
	if err := decodeJSON(r, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.MessageID == "" || strings.TrimSpace(body.Text) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("message_id and text required"))
		return
	}
	if len(body.Text) > maxBotText {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("text longer than %d bytes", maxBotText))
		return
	}
	if err := bb.BotEdit(r.Context(), body.MessageID, body.Text); err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, OKResult{OK: true})
}

func (s *Server) handleBotReact(w http.ResponseWriter, r *http.Request) {
	bb, ok := s.bot(w)
	if !ok {
		return
	}
	var body BotReactBody
	if err := decodeJSON(r, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.MessageID == "" || body.Emoji == "" {
		writeErr(w, http.StatusBadRequest, errors.New("message_id and emoji required"))
		return
	}
	if err := bb.BotReact(r.Context(), body.MessageID, body.Emoji); err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, OKResult{OK: true})
}

func (s *Server) handleBotFile(w http.ResponseWriter, r *http.Request) {
	fb, ok := s.be.(BotFileBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("bot files are not supported by this daemon"))
		return
	}
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("multipart form: %w", err))
		return
	}
	defer func() { _ = r.MultipartForm.RemoveAll() }()
	file, header, err := r.FormFile("file")
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("file: %w", err))
		return
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxBotFile+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("file: %w", err))
		return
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
		writeErr(w, http.StatusBadRequest, errors.New("chat_id required"))
		return
	case len(data) == 0:
		writeErr(w, http.StatusBadRequest, errors.New("empty file"))
		return
	case len(data) > MaxBotFile:
		writeErr(w, http.StatusRequestEntityTooLarge, fmt.Errorf("file larger than %d bytes", MaxBotFile))
		return
	case req.Name == "" || req.Name == "." || req.Name == "/":
		writeErr(w, http.StatusBadRequest, errors.New("file name required"))
		return
	case req.InThread && req.ReplyTo == "":
		writeErr(w, http.StatusBadRequest, errors.New("in_thread needs reply_to"))
		return
	}
	sent, err := fb.BotSendFile(r.Context(), req)
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, sent)
}

func decodeJSON(r *http.Request, v any) error {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}
