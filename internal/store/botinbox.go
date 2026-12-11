package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The bot inbox holds messages people addressed to a connector's bot (see
// connectors.BotInboxItem), in arrival order, so an agent answering as the bot
// can read them from a cursor and lose none across its own restarts. Entries
// older than botInboxKeep are pruned as new ones arrive.
const botInboxSchema = `
CREATE TABLE IF NOT EXISTS bot_inbox (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    platform    TEXT NOT NULL,
    event_id    TEXT NOT NULL UNIQUE,
    received_at TEXT NOT NULL,
    item        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS bot_inbox_platform_seq ON bot_inbox(platform, seq);
`

const botInboxKeep = 14 * 24 * time.Hour

// BotInboxEntry is one stored bot inbox item and its position.
type BotInboxEntry struct {
	Seq  int64           `json:"seq"`
	Item json.RawMessage `json:"item"`
	// Class is ClassNeedsApproval for a message from someone not on the allow
	// list (BotFrom.Requests); empty otherwise.
	Class string `json:"class,omitempty"`
}

// ClassNeedsApproval marks a bot inbox entry from someone the bot does not
// serve on its own: a request its owner has to approve first.
const ClassNeedsApproval = "needs_approval"

// AppendBotInbox stores an addressed message once (by event id). It returns
// false when the message was already there.
func (s *Store) AppendBotInbox(ctx context.Context, platform, eventID string, item any, now time.Time) (bool, error) {
	if platform == "" || eventID == "" {
		return false, errors.New("bot inbox: platform and event id required")
	}
	b, err := json.Marshal(item)
	if err != nil {
		return false, fmt.Errorf("bot inbox: marshal: %w", err)
	}
	res, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO bot_inbox(platform, event_id, received_at, item) VALUES (?, ?, ?, ?)`,
		platform, eventID, now.UTC().Format(time.RFC3339Nano), string(b))
	if err != nil {
		return false, fmt.Errorf("bot inbox: insert: %w", err)
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		cutoff := now.Add(-botInboxKeep).UTC().Format(time.RFC3339Nano)
		if _, err := s.db.ExecContext(ctx, `DELETE FROM bot_inbox WHERE received_at < ?`, cutoff); err != nil {
			return true, fmt.Errorf("bot inbox: prune: %w", err)
		}
	}
	return n > 0, nil
}

// BotInbox returns up to limit entries of platform after seq, oldest first, and
// the highest seq the inbox has for the platform (0 when it is empty). A
// negative after returns no entries: a new reader starts from the returned
// last seq instead of replaying what came before it.
//
// A non-nil from.Senders returns only messages to the bot from those senders
// (platform user ids, as the item's sender_id): their direct messages, and
// with from.Groups also their group messages (which the inbox holds only when
// they mention the bot). An empty non-nil list returns none.
func (s *Store) BotInbox(ctx context.Context, platform string, after int64, limit int, from BotFrom) ([]BotInboxEntry, int64, error) {
	var last int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) FROM bot_inbox WHERE platform = ?`, platform).Scan(&last); err != nil {
		return nil, 0, fmt.Errorf("bot inbox: last seq: %w", err)
	}
	entries := []BotInboxEntry{}
	if after < 0 || (from.Senders != nil && len(from.Senders) == 0 && !from.Requests) {
		return entries, last, nil
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	query := `SELECT seq, item, '' FROM bot_inbox WHERE platform = ? AND seq > ?`
	args := []any{platform, after}
	if from.Senders != nil {
		types := `json_extract(item, '$.chat_type') = 'dm'`
		if from.Groups {
			types = `json_extract(item, '$.chat_type') IN ('dm', 'group')`
		}
		cond, condArgs := sendersCond(from.Senders)
		if from.Requests {
			// Everyone else's direct messages and group @mentions, marked. A
			// reply in the bot's thread without a mention ("via": "thread")
			// continues a conversation: it is not a request from someone new.
			query = `SELECT seq, item, CASE WHEN ` + cond + ` THEN '' ELSE '` + ClassNeedsApproval + `' END FROM bot_inbox WHERE platform = ? AND seq > ?`
			args = append(append([]any{}, condArgs...), platform, after)
			query += ` AND ((` + types + ` AND ` + cond + `) OR (json_extract(item, '$.chat_type') IN ('dm', 'group') AND NOT ` + cond +
				` AND COALESCE(json_extract(item, '$.via'), '') != 'thread'))`
			args = append(append(args, condArgs...), condArgs...)
		} else {
			query += ` AND ` + types + ` AND ` + cond
			args = append(args, condArgs...)
		}
	}
	query += ` ORDER BY seq LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("bot inbox: query: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var e BotInboxEntry
		var item string
		if err := rows.Scan(&e.Seq, &item, &e.Class); err != nil {
			return nil, 0, fmt.Errorf("bot inbox: scan: %w", err)
		}
		e.Item = json.RawMessage(item)
		entries = append(entries, e)
	}
	return entries, last, rows.Err()
}

// BotFrom filters the bot inbox by sender. A nil Senders lets everything through.
type BotFrom struct {
	// Senders are the platform user ids whose messages to the bot are shown.
	Senders []string
	// Groups also shows their group messages that mention the bot, not only
	// their direct messages.
	Groups bool
	// Requests also shows everyone else's direct messages to the bot and group
	// messages that mention it, with Class ClassNeedsApproval.
	Requests bool
}

// sendersCond is the SQL condition "sent by one of senders" over bot_inbox.item.
func sendersCond(senders []string) (string, []any) {
	if len(senders) == 0 {
		return `0`, nil
	}
	args := []any{}
	marks := make([]string, 0, len(senders))
	for _, s := range senders {
		marks = append(marks, "?")
		args = append(args, s)
	}
	return `json_extract(item, '$.sender_id') IN (` + strings.Join(marks, ",") + `)`, args
}

// BotChatAllowed reports whether one of senders wrote to the bot in chatID
// (canonical, "lark:oc_…") recently enough: a direct message since dmSince, or,
// when groupSince is not zero, a group message (one that mentioned the bot)
// since groupSince.
func (s *Store) BotChatAllowed(ctx context.Context, platform, chatID string, senders []string, dmSince, groupSince time.Time) (bool, error) {
	if len(senders) == 0 || chatID == "" {
		return false, nil
	}
	cond, condArgs := sendersCond(senders)
	when := `(json_extract(item, '$.chat_type') = 'dm' AND received_at >= ?)`
	args := []any{platform, chatID, dmSince.UTC().Format(time.RFC3339Nano)}
	if !groupSince.IsZero() {
		when = `(` + when + ` OR (json_extract(item, '$.chat_type') = 'group' AND received_at >= ?))`
		args = append(args, groupSince.UTC().Format(time.RFC3339Nano))
	}
	args = append(args, condArgs...)
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM bot_inbox WHERE platform = ? AND json_extract(item, '$.chat_id') = ? AND `+when+` AND `+cond, args...).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("bot inbox: chat check: %w", err)
	}
	return n > 0, nil
}

// BotInboxChat names the chat of a message in the bot inbox, by its id.
func (s *Store) BotInboxChat(ctx context.Context, msgID string) (chatID string, ok bool, err error) {
	err = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(json_extract(item, '$.chat_id'), '') FROM bot_inbox WHERE event_id = ?`, msgID).Scan(&chatID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("bot inbox: message chat: %w", err)
	}
	return chatID, chatID != "", nil
}
