package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// A bot request is a message to the bot from someone the bot does not serve on
// its own (a bot inbox entry of class ClassNeedsApproval). Before its owner
// decides, the bot may post one short acknowledgement in reply; once the owner
// approves it, the bot may reply to it for a while; once the owner rejects it,
// the bot may post one closing note. This table keeps what was posted and
// decided, by the request's message id. bot_request_posts keeps the id of
// each message the bot posted for a request (an acknowledgement or a closing
// note), so other readers can tell the queue's own posts by who sent them.
const botRequestSchema = `
CREATE TABLE IF NOT EXISTS bot_requests (
    event_id    TEXT PRIMARY KEY,
    platform    TEXT NOT NULL,
    chat_id     TEXT NOT NULL,
    acks        INTEGER NOT NULL DEFAULT 0,
    first_ack   TEXT NOT NULL DEFAULT '',
    decision    TEXT NOT NULL DEFAULT '',
    decided_at  TEXT NOT NULL DEFAULT '',
    open_until  TEXT NOT NULL DEFAULT '',
    closed      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS bot_requests_first_ack ON bot_requests(first_ack);
CREATE INDEX IF NOT EXISTS bot_requests_chat ON bot_requests(chat_id, open_until);
CREATE TABLE IF NOT EXISTS bot_request_posts (
    message_id TEXT PRIMARY KEY,
    event_id   TEXT NOT NULL
);
`

// Decisions on a bot request.
const (
	BotRequestApproved = "approved"
	BotRequestRejected = "rejected"
)

// ErrBotRequestDecided is returned when a request was already decided: a
// decision is made once.
var ErrBotRequestDecided = errors.New("the request was already decided")

// BotRequest is what is known of a request.
type BotRequest struct {
	ID        string
	ChatID    string
	Acks      int
	Decision  string
	OpenUntil time.Time
	// Closed is set once a message was posted for it after the decision.
	Closed bool
}

func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// BotRequestState returns the request's record; ok is false when nothing was
// posted for it or decided yet.
func (s *Store) BotRequestState(ctx context.Context, id string) (BotRequest, bool, error) {
	var r BotRequest
	var until string
	err := s.db.QueryRowContext(ctx,
		`SELECT event_id, chat_id, acks, decision, open_until, closed FROM bot_requests WHERE event_id = ?`, id).
		Scan(&r.ID, &r.ChatID, &r.Acks, &r.Decision, &until, &r.Closed)
	if errors.Is(err, sql.ErrNoRows) {
		return BotRequest{}, false, nil
	}
	if err != nil {
		return BotRequest{}, false, fmt.Errorf("bot request: %w", err)
	}
	if until != "" {
		r.OpenUntil, _ = time.Parse(time.RFC3339Nano, until)
	}
	return r, true, nil
}

// BotRequestFirstAcks counts the requests first acknowledged since `since`,
// in chatID (all chats when it is empty).
func (s *Store) BotRequestFirstAcks(ctx context.Context, chatID string, since time.Time) (int, error) {
	query := `SELECT COUNT(*) FROM bot_requests WHERE first_ack != '' AND first_ack >= ?`
	args := []any{ts(since)}
	if chatID != "" {
		query += ` AND chat_id = ?`
		args = append(args, chatID)
	}
	var n int
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("bot request acks: %w", err)
	}
	return n, nil
}

// RecordBotRequestAck counts one message posted for the request; sentID is
// that message's id (empty: not known).
func (s *Store) RecordBotRequestAck(ctx context.Context, platform, id, chatID, sentID string, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO bot_requests(event_id, platform, chat_id, acks, first_ack) VALUES (?, ?, ?, 1, ?)
ON CONFLICT(event_id) DO UPDATE SET acks = acks + 1, closed = CASE WHEN decision != '' THEN 1 ELSE closed END`, id, platform, chatID, ts(now))
	if err != nil {
		return fmt.Errorf("bot request ack: %w", err)
	}
	if sentID != "" {
		if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO bot_request_posts(message_id, event_id) VALUES (?, ?)`, sentID, id); err != nil {
			return fmt.Errorf("bot request ack: %w", err)
		}
	}
	return nil
}

// IsBotRequestPost reports whether the bot posted messageID for a request.
func (s *Store) IsBotRequestPost(ctx context.Context, messageID string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM bot_request_posts WHERE message_id = ?`, messageID).Scan(&n)
	return n > 0, err
}

// DecideBotRequest records the owner's decision, once. An approval keeps the
// request open for replies until openUntil.
func (s *Store) DecideBotRequest(ctx context.Context, platform, id, chatID, decision string, now, openUntil time.Time) error {
	if decision != BotRequestApproved && decision != BotRequestRejected {
		return fmt.Errorf("bot request: unknown decision %q", decision)
	}
	until := ""
	if decision == BotRequestApproved {
		until = ts(openUntil)
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO bot_requests(event_id, platform, chat_id, decision, decided_at, open_until) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(event_id) DO UPDATE SET decision = excluded.decision, decided_at = excluded.decided_at, open_until = excluded.open_until
WHERE bot_requests.decision = ''`, id, platform, chatID, decision, ts(now), until)
	if err != nil {
		return fmt.Errorf("bot request decision: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrBotRequestDecided
	}
	return nil
}

// BotRequestOpen reports whether the request `id` in chatID was approved and
// is still open at now.
func (s *Store) BotRequestOpen(ctx context.Context, id, chatID string, now time.Time) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM bot_requests WHERE event_id = ? AND chat_id = ? AND decision = ? AND open_until > ?`,
		id, chatID, BotRequestApproved, ts(now)).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("bot request open: %w", err)
	}
	return n > 0, nil
}

// BotRequestChatOpen reports whether some approved request in chatID is still
// open at now.
func (s *Store) BotRequestChatOpen(ctx context.Context, chatID string, now time.Time) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM bot_requests WHERE chat_id = ? AND decision = ? AND open_until > ?`,
		chatID, BotRequestApproved, ts(now)).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("bot request chat open: %w", err)
	}
	return n > 0, nil
}
