// Package openenvelope implements a read-only switchboard Connector for an
// OpenEnvelope server's change feed (GET /api/agent/events): where its owner
// arrives, leaves and moves (from a phone's location feed), and the answers the
// owner gives to questions assistants asked on the phone.
//
// Design:
//   - The account is the OpenEnvelope household member the token reads for
//     (account_id "openenvelope:<member>", from /api/agent/whoami).
//   - Two chats of the new "context" type: "openenvelope:<member>:location" (arrivals,
//     departures, sampled points; system messages) and "openenvelope:<member>:phone"
//     (answers, text messages from the owner).
//   - The token needs only the "events" scope. It lives in a 0600 file; the daemon
//     reads it per request and never logs it.
//   - The feed's cursor is saved after each page is stored, so a restart resumes
//     where it stopped. Event ids are stable, so a page replayed after a crash is
//     deduplicated by the store.
//   - Read-only: Send and React are unsupported.
package openenvelope

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// Defaults for Config's zero values.
const (
	DefaultPollInterval = time.Minute
	MinPollInterval     = 5 * time.Second
	pageSize            = 200
	maxPagesPerTick     = 50
	maxBackoff          = 15 * time.Minute
)

// Config configures the connector.
type Config struct {
	BaseURL      string // e.g. http://127.0.0.1:3101
	TokenFile    string // file holding the "oer.<name>.<secret>" token (events scope)
	StatePath    string // default ~/.switchboard/openenvelope-state.json
	PollInterval time.Duration
	HTTPClient   *http.Client
	Logger       *slog.Logger
}

// Event is one entry of OpenEnvelope's /api/agent/events feed.
type Event struct {
	Cursor     string          `json:"cursor"`
	ID         string          `json:"id"`
	Kind       string          `json:"kind"`
	At         int64           `json:"at"`
	RecordedAt int64           `json:"recordedAt"`
	Data       json.RawMessage `json:"data"`
}

type page struct {
	Events []Event `json:"events"`
	Next   string  `json:"next"`
	More   bool    `json:"more"`
}

type stateFile struct {
	Member string `json:"member,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

// Connector is the OpenEnvelope implementation of connectors.Connector.
type Connector struct {
	cfg  Config
	http *http.Client
	log  *slog.Logger

	mu        sync.Mutex
	retry     connectors.StoreRetry
	state     stateFile
	connected bool
	lastErr   error
}

var (
	_ connectors.Connector            = (*Connector)(nil)
	_ connectors.ChatMetadataProvider = (*Connector)(nil)
)

// DefaultStatePath is where the connector keeps its cursor.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "openenvelope-state.json")
}

// New validates cfg and loads the saved cursor.
func New(cfg Config) (*Connector, error) {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.BaseURL == "" {
		return nil, errors.New("openenvelope: base URL is required")
	}
	if u, err := url.Parse(cfg.BaseURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("openenvelope: bad base URL %q", cfg.BaseURL)
	}
	if cfg.TokenFile == "" {
		return nil, errors.New("openenvelope: token file is required")
	}
	if cfg.StatePath == "" {
		cfg.StatePath = DefaultStatePath()
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	cfg.PollInterval = max(cfg.PollInterval, MinPollInterval)
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	c := &Connector{cfg: cfg, http: client, log: cfg.Logger}
	b, err := privatefs.ReadSecret(cfg.StatePath)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return nil, fmt.Errorf("openenvelope: read state: %w", err)
	default:
		if err := json.Unmarshal(b, &c.state); err != nil {
			return nil, fmt.Errorf("openenvelope: parse state: %w", err)
		}
	}
	return c, nil
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformOpenEnvelope }

// Connect polls until ctx ends. Errors back off; they never end the loop.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	backoff := c.cfg.PollInterval
	for {
		err := c.Tick(ctx, out)
		c.mu.Lock()
		c.connected, c.lastErr = err == nil, err
		c.mu.Unlock()
		wait := c.cfg.PollInterval
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			backoff = min(backoff*2, maxBackoff)
			wait = backoff
			c.log.Warn("openenvelope: poll failed; backing off", "err", err, "wait", wait)
		} else {
			backoff = c.cfg.PollInterval
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// errAuth marks a refused token: Status reports it as needing setup.
var errAuth = errors.New("token refused")

func (c *Connector) get(ctx context.Context, path string, into any) error {
	tok, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("read token file: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.BaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%s: HTTP %d: %w", path, resp.StatusCode, errAuth)
	default:
		return fmt.Errorf("%s: HTTP %d", path, resp.StatusCode)
	}
	return json.Unmarshal(body, into)
}

func (c *Connector) member(ctx context.Context) (string, error) {
	var who struct {
		Member string   `json:"member"`
		Scopes []string `json:"scopes"`
	}
	if err := c.get(ctx, "/api/agent/whoami", &who); err != nil {
		return "", err
	}
	if who.Member == "" {
		return "", errors.New("whoami: no member")
	}
	has := false
	for _, s := range who.Scopes {
		has = has || s == "events"
	}
	if !has {
		return "", fmt.Errorf("token lacks the events scope: %w", errAuth)
	}
	return who.Member, nil
}

// Tick reads the feed from the saved cursor until it is caught up (or a page cap).
func (c *Connector) Tick(ctx context.Context, out chan<- event.Message) error {
	member, err := c.member(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.state.Member != member {
		// Another member's cursor means nothing here: start this one's feed from the beginning.
		c.state = stateFile{Member: member}
	}
	cursor := c.state.Cursor
	c.mu.Unlock()
	for i := 0; i < maxPagesPerTick; i++ {
		var p page
		if err := c.get(ctx, "/api/agent/events?limit="+fmt.Sprint(pageSize)+"&after="+url.QueryEscape(cursor), &p); err != nil {
			return err
		}
		var msgs []event.Message
		for _, e := range p.Events {
			if m, ok := toMessage(member, e); ok {
				msgs = append(msgs, m)
			}
		}
		// The cursor moves past a page only once its events are stored: a restart
		// in between reads the page again (ingest is idempotent by id).
		if err := c.retry.Settle(c.log, "openenvelope", cursor, connectors.EmitStored(ctx, out, msgs)); err != nil {
			return err
		}
		if p.Next != "" && p.Next != cursor {
			cursor = p.Next
			if err := c.save(member, cursor); err != nil {
				return err
			}
		}
		if !p.More {
			return nil
		}
	}
	return nil
}

func (c *Connector) save(member, cursor string) error {
	c.mu.Lock()
	c.state = stateFile{Member: member, Cursor: cursor}
	b, err := json.Marshal(c.state)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.cfg.StatePath), 0o700); err != nil {
		return err
	}
	return privatefs.WriteFile(c.cfg.StatePath, b)
}

// Backfill re-reads the whole feed: the server keeps it, so history is the same path.
func (c *Connector) Backfill(ctx context.Context, _ string, since time.Time, out chan<- event.Message) error {
	member, err := c.member(ctx)
	if err != nil {
		return err
	}
	cursor := ""
	for {
		var p page
		if err := c.get(ctx, "/api/agent/events?limit="+fmt.Sprint(pageSize)+"&after="+url.QueryEscape(cursor), &p); err != nil {
			return err
		}
		for _, e := range p.Events {
			m, ok := toMessage(member, e)
			if !ok || m.TS.Before(since) {
				continue
			}
			m.Source = event.SourceBackfill
			select {
			case out <- m:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if !p.More || p.Next == "" || p.Next == cursor {
			return nil
		}
		cursor = p.Next
	}
}

// ChatMetadata names the two chats.
func (c *Connector) ChatMetadata(_ context.Context) ([]connectors.ChatMeta, error) {
	c.mu.Lock()
	member := c.state.Member
	c.mu.Unlock()
	if member == "" {
		return nil, nil
	}
	return []connectors.ChatMeta{
		{ChatID: chatID(member, "location"), Title: "Location (OpenEnvelope)"},
		{ChatID: chatID(member, "phone"), Title: "Phone answers (OpenEnvelope)"},
	}, nil
}

// Send is unsupported: the connector only reads.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errors.New("send not supported on openenvelope (read-only connector)")
}

// React is unsupported.
func (c *Connector) React(context.Context, string, string, string) error {
	return errors.New("react not supported on openenvelope (read-only connector)")
}

// Login reports the status; the token is provisioned outside switchboard.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.Status(ctx) }

// Status reports whether the last poll worked.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.connected:
		return connectors.LoginStatus{Connected: true, Detail: "openenvelope: polling"}, nil
	case c.lastErr != nil:
		return connectors.LoginStatus{NeedsAuth: errors.Is(c.lastErr, errAuth), Detail: "openenvelope: " + c.lastErr.Error()}, nil
	}
	return connectors.LoginStatus{Detail: "openenvelope: starting"}, nil
}
