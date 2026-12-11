// Package larkmail implements the switchboard Connector for Lark Mail (the
// user's mailbox) through Lark's native Mail Open API.
//
// It mirrors the Gmail connector's canonical event shape: an email thread is a
// chat (chat_type="email"), To/Cc addresses are mentions, text is
// "Subject\n\nbody". The canonical event id is
// "larkmail:<RFC822 Message-ID>" so the store can dedupe the same mail seen in
// Gmail and Lark Mail on the Message-ID key. The connector is READ-ONLY (Send
// and React are unsupported).
//
// Connect polls each configured folder (the API has no push): list page 1,
// fetch ids not yet seen, emit them as live. The ids already read are the
// cursor: with a StatePath they survive a restart, so catch-up pages back only
// to the first id it already knows and refetches nothing. The caller supplies
// a token func (the daemon passes the Lark connector's UserAccessToken) so no
// second refresh token is held here; the connector only reads (list and get).
//
// Privacy: logs carry ids and counts only, never subjects/bodies/addresses.
package larkmail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	// DefaultBaseURL is the Lark Mail Open API root for the authenticated user.
	DefaultBaseURL = "https://open.larksuite.com/open-apis/mail/v1/user_mailboxes/me"

	defaultPollInterval = 60 * time.Second
	pageSize            = 20
	maxLivePages        = 5  // without a cursor: how far the first poll reaches back
	maxCatchupPages     = 50 // with a cursor: how far a poll may page to reach it
	cursorPerFolder     = 1000
	maxBackfillPages    = 50
	seenCap             = 20000
	maxAttempts         = 4
)

// retryBase is the first backoff delay for 429/5xx and Lark's rate-limit codes
// (a var so tests can shrink it).
var retryBase = 1 * time.Second

// rateLimitCodes are Lark API codes that mean "too many requests, try later":
// retried with backoff like an HTTP 429.
var rateLimitCodes = map[int]bool{99991400: true} // "request trigger frequency limit"

// Config configures the Lark Mail connector.
type Config struct {
	Token        func(context.Context) (string, error) // Lark user access token provider
	Account      string                                // owner address (lowercased for ids)
	Folders      []string                              // default: INBOX + SENT
	PollInterval time.Duration                         // default 60s
	HTTPClient   *http.Client
	BaseURL      string // default DefaultBaseURL; overridable for tests
	// StatePath is the cursor file: the message ids already read per folder.
	// "" keeps the cursor in memory only (a restart rereads the newest pages).
	StatePath string
	// MinInterval spaces API requests so catch-up stays under Lark's rate
	// limit. Default 100ms; negative disables.
	MinInterval time.Duration
	Logger      *slog.Logger
}

// Connector is the Lark Mail implementation of connectors.Connector.
type Connector struct {
	cfg   Config
	log   *slog.Logger
	http  *http.Client
	now   func() time.Time
	seen  *seenSet
	cur   *cursor
	calls connectors.CallMeter

	paceMu   sync.Mutex
	lastCall time.Time

	mu        sync.Mutex
	connected bool
}

// New validates cfg and builds the connector.
func New(cfg Config) (*Connector, error) {
	if cfg.Token == nil {
		return nil, errors.New("larkmail: Config.Token is required")
	}
	cfg.Account = strings.ToLower(strings.TrimSpace(cfg.Account))
	if cfg.Account == "" {
		return nil, errors.New("larkmail: Config.Account is required")
	}
	if len(cfg.Folders) == 0 {
		cfg.Folders = []string{"INBOX", "SENT"}
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MinInterval == 0 {
		cfg.MinInterval = 100 * time.Millisecond
	}
	cur, err := loadCursor(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	c := &Connector{
		cfg:  cfg,
		log:  cfg.Logger,
		now:  time.Now,
		seen: newSeenSet(seenCap),
		cur:  cur,
	}
	hc := *cfg.HTTPClient
	hc.Transport = c.calls.Transport(hc.Transport)
	c.http = &hc
	for _, ids := range cur.Folders {
		for i := len(ids) - 1; i >= 0; i-- {
			c.seen.add(ids[i])
		}
	}
	return c, nil
}

// pace waits until MinInterval has passed since the last request.
func (c *Connector) pace(ctx context.Context) error {
	if c.cfg.MinInterval <= 0 {
		return nil
	}
	c.paceMu.Lock()
	wait := time.Until(c.lastCall.Add(c.cfg.MinInterval))
	if wait < 0 {
		wait = 0
	}
	c.lastCall = time.Now().Add(wait)
	c.paceMu.Unlock()
	if wait == 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait):
		return nil
	}
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformLarkMail }

// APICalls implements connectors.CallReporter: Lark Mail API requests (the
// token refresh is the Lark app instance's).
func (c *Connector) APICalls() connectors.CallStats { return c.calls.Stats() }

// --- HTTP client ----------------------------------------------------------

// apiError is a non-zero Lark API code (or a non-2xx HTTP status).
type apiError struct {
	HTTP int
	Code int
	Msg  string
}

func (e *apiError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("lark mail api: code %d: %s", e.Code, e.Msg)
	}
	return fmt.Sprintf("lark mail api: http %d: %s", e.HTTP, e.Msg)
}

// get performs an authenticated GET and returns the envelope's "data" value.
// 429/5xx and transport errors are retried with exponential backoff.
func (c *Connector) get(ctx context.Context, path string, q url.Values) (json.RawMessage, error) {
	u := c.cfg.BaseURL + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var lastErr error
	delay := retryBase
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
			delay *= 2
		}
		if err := c.pace(ctx); err != nil {
			return nil, err
		}
		tok, err := c.cfg.Token(ctx)
		if err != nil {
			return nil, fmt.Errorf("larkmail: token: %w", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = fmt.Errorf("larkmail: request: %w", err)
			continue
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = &apiError{HTTP: resp.StatusCode, Msg: "retryable status"}
			if ra, e := strconv.Atoi(resp.Header.Get("Retry-After")); e == nil && ra > 0 && ra <= 60 {
				delay = time.Duration(ra) * time.Second
			}
			continue
		}
		if rerr != nil {
			lastErr = fmt.Errorf("larkmail: read body: %w", rerr)
			continue
		}
		var env struct {
			Code int             `json:"code"`
			Msg  string          `json:"msg"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return nil, &apiError{HTTP: resp.StatusCode, Msg: "undecodable response"}
		}
		if rateLimitCodes[env.Code] {
			lastErr = &apiError{HTTP: resp.StatusCode, Code: env.Code, Msg: env.Msg}
			continue
		}
		if env.Code != 0 {
			return nil, &apiError{HTTP: resp.StatusCode, Code: env.Code, Msg: env.Msg}
		}
		if resp.StatusCode >= 400 {
			return nil, &apiError{HTTP: resp.StatusCode, Msg: env.Msg}
		}
		return env.Data, nil
	}
	return nil, lastErr
}

type listPage struct {
	IDs       []string
	HasMore   bool
	PageToken string
}

func (c *Connector) listPage(ctx context.Context, folder string, size int, pageToken string) (listPage, error) {
	q := url.Values{"folder_id": {folder}, "page_size": {strconv.Itoa(size)}}
	if pageToken != "" {
		q.Set("page_token", pageToken)
	}
	data, err := c.get(ctx, "/messages", q)
	if err != nil {
		return listPage{}, err
	}
	var d struct {
		Items     []string `json:"items"`
		HasMore   bool     `json:"has_more"`
		PageToken string   `json:"page_token"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return listPage{}, fmt.Errorf("larkmail: decode list: %w", err)
	}
	return listPage{IDs: d.Items, HasMore: d.HasMore, PageToken: d.PageToken}, nil
}

// fetch GETs one message and maps it. ok=false means the payload was unusable.
func (c *Connector) fetch(ctx context.Context, id, src string) (event.Message, bool, error) {
	data, err := c.get(ctx, "/messages/"+url.PathEscape(id), nil)
	if err != nil {
		return event.Message{}, false, err
	}
	var d struct {
		Message json.RawMessage `json:"message"`
	}
	if err := json.Unmarshal(data, &d); err != nil || len(d.Message) == 0 {
		return event.Message{}, false, nil
	}
	m, ok := mapMessage(d.Message, c.cfg.Account, src, c.now().UTC())
	return m, ok, nil
}

// emit sends to out, respecting ctx. Returns false when ctx ended.
func (c *Connector) emit(ctx context.Context, out chan<- event.Message, m event.Message) bool {
	select {
	case out <- m:
		return true
	case <-ctx.Done():
		return false
	}
}

// --- Connect (live poll) --------------------------------------------------

// Connect polls each folder every PollInterval until ctx is cancelled.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
	}()

	t := time.NewTicker(c.cfg.PollInterval)
	defer t.Stop()
	for {
		for _, f := range c.cfg.Folders {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := c.pollFolder(ctx, f, out); err != nil && ctx.Err() == nil {
				c.log.Warn("larkmail: poll failed; will retry", "folder", f, "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// pollFolder lists page 1 and emits unseen messages (oldest first within a
// page). While every id on a page was unseen it follows page_token: up to
// maxCatchupPages when the folder has a cursor (to reach the last id read),
// maxLivePages on a first run (Backfill reaches further back). The ids read
// become the folder's cursor.
func (c *Connector) pollFolder(ctx context.Context, folder string, out chan<- event.Message) error {
	limit := maxLivePages
	if c.cur.has(folder) {
		limit = maxCatchupPages
	}
	var read []string // ids of this poll, newest first
	defer func() {
		if len(read) == 0 && c.cur.has(folder) {
			return
		}
		if err := c.cur.record(folder, read); err != nil {
			c.log.Warn("larkmail: cursor save failed", "folder", folder, "err", err)
		}
	}()
	token := ""
	for page := 0; page < limit; page++ {
		lp, err := c.listPage(ctx, folder, pageSize, token)
		if err != nil {
			return err
		}
		var unseen []string
		for _, id := range lp.IDs {
			if !c.seen.has(id) {
				unseen = append(unseen, id)
			}
		}
		emitted := 0
		var done []string
		for i := len(unseen) - 1; i >= 0; i-- { // list is newest-first
			id := unseen[i]
			m, ok, err := c.fetch(ctx, id, event.SourceLive)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				c.log.Warn("larkmail: fetch failed; will retry", "folder", folder, "id", id, "err", err)
				continue // not marked seen: retried next poll
			}
			if ok && !c.emit(ctx, out, m) {
				return ctx.Err()
			}
			c.seen.add(id)
			done = append([]string{id}, done...)
			if ok {
				emitted++
			}
		}
		read = append(read, done...)
		if len(unseen) > 0 {
			c.log.Debug("larkmail: polled", "folder", folder, "page", page, "listed", len(lp.IDs), "emitted", emitted)
		}
		if len(lp.IDs) == 0 || len(unseen) != len(lp.IDs) || !lp.HasMore || lp.PageToken == "" {
			return nil
		}
		token = lp.PageToken
	}
	return nil
}

// --- Backfill -------------------------------------------------------------

// Backfill pages each folder newest-first until internal_date < since (bounded
// to 50 pages per folder). chatID "" backfills everything; a larkmail chat id
// restricts emission to that thread (its account must be this connector's).
func (c *Connector) Backfill(ctx context.Context, chatID string, since time.Time, out chan<- event.Message) error {
	if chatID == "all" {
		chatID = ""
	}
	if chatID != "" {
		if acc, _ := parseChatID(chatID); acc != c.cfg.Account {
			return fmt.Errorf("larkmail backfill: unknown account in chat %q", chatID)
		}
	}
	for _, f := range c.cfg.Folders {
		if err := c.backfillFolder(ctx, f, chatID, since, out); err != nil {
			return err
		}
	}
	return nil
}

func (c *Connector) backfillFolder(ctx context.Context, folder, chatID string, since time.Time, out chan<- event.Message) error {
	token := ""
	for page := 0; page < maxBackfillPages; page++ {
		lp, err := c.listPage(ctx, folder, pageSize, token)
		if err != nil {
			return err
		}
		for _, id := range lp.IDs {
			m, ok, err := c.fetch(ctx, id, event.SourceBackfill)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				c.log.Warn("larkmail backfill: fetch failed", "folder", folder, "id", id, "err", err)
				continue
			}
			if !ok {
				continue
			}
			if !since.IsZero() && !m.TS.IsZero() && m.TS.Before(since) {
				return nil // newest-first: everything after is older
			}
			if chatID != "" && m.ChatID != chatID {
				continue
			}
			if !c.emit(ctx, out, m) {
				return ctx.Err()
			}
		}
		if !lp.HasMore || lp.PageToken == "" || len(lp.IDs) == 0 {
			return nil
		}
		token = lp.PageToken
	}
	return nil
}

// --- Unsupported ops ------------------------------------------------------

// Send is unsupported: the Lark Mail connector is read-only.
func (c *Connector) Send(_ context.Context, _ connectors.SendRequest) (string, error) {
	return "", errors.New("send not supported on larkmail (read-only connector)")
}

// React is unsupported on Lark Mail.
func (c *Connector) React(_ context.Context, _, _, _ string) error {
	return errors.New("react not supported on larkmail (read-only connector)")
}

// --- Login / Status -------------------------------------------------------

// Login verifies the shared Lark session can read mail. Auth itself is driven
// by the Lark connector; failures here are reported in Detail.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.check(ctx) }

// Status reports whether a token can be minted and the mail API answers.
func (c *Connector) Status(ctx context.Context) (connectors.LoginStatus, error) { return c.check(ctx) }

func (c *Connector) check(ctx context.Context) (connectors.LoginStatus, error) {
	if _, err := c.cfg.Token(ctx); err != nil {
		return connectors.LoginStatus{NeedsAuth: true, Detail: "larkmail: no Lark user token: " + err.Error()}, nil
	}
	if _, err := c.listPage(ctx, "INBOX", 1, ""); err != nil {
		var ae *apiError
		needs := errors.As(err, &ae) && (ae.HTTP == http.StatusUnauthorized || ae.HTTP == http.StatusForbidden || ae.Code != 0)
		return connectors.LoginStatus{NeedsAuth: needs, Detail: "larkmail: mail API check failed: " + err.Error()}, nil
	}
	return connectors.LoginStatus{Connected: true, Detail: "larkmail: mailbox reachable"}, nil
}

// --- seen set -------------------------------------------------------------

// seenSet is a bounded FIFO-evicting set of Lark message ids.
type seenSet struct {
	mu   sync.Mutex
	cap  int
	m    map[string]struct{}
	ring []string
	next int
}

func newSeenSet(cap int) *seenSet {
	return &seenSet{cap: cap, m: make(map[string]struct{}, cap), ring: make([]string, 0, cap)}
}

func (s *seenSet) has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[id]
	return ok
}

func (s *seenSet) add(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[id]; ok {
		return
	}
	if len(s.ring) < s.cap {
		s.ring = append(s.ring, id)
	} else {
		delete(s.m, s.ring[s.next])
		s.ring[s.next] = id
		s.next = (s.next + 1) % s.cap
	}
	s.m[id] = struct{}{}
}

var _ connectors.Connector = (*Connector)(nil)
