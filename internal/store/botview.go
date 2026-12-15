package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// The bot inbox as a view of a bot account's feed (daemon/botview.go): the
// sightings of the bot's account that may address it, in feed order.

// BotFeedRow is one sighting of a bot account: its feed seq and the message,
// raw payload included.
type BotFeedRow struct {
	Seq     int64
	Message event.Message
}

// BotFeedCandidates returns up to limit sightings of account after seq after,
// oldest first, that could address the account's bot: direct messages, and
// group messages that mention botID or reply to another message. Reactions,
// edits, deletes and system events never do.
func (s *Store) BotFeedCandidates(ctx context.Context, account, botID string, after int64, limit int) ([]BotFeedRow, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.roDB.QueryContext(ctx, `
		SELECT f.seq, f.event_id FROM event_feed f JOIN messages m ON m.id = f.event_id
		WHERE f.account_id = ? AND f.seq > ? AND m.deleted = 0
		  AND m.kind NOT IN (?, ?, ?, ?)
		  AND (m.chat_type = ? OR m.reply_to != '' OR (? != '' AND instr(m.mentions, ?) > 0))
		ORDER BY f.seq LIMIT ?`,
		account, after, event.KindReaction, event.KindEdit, event.KindDelete, event.KindSystem,
		event.ChatDM, botID, `"`+botID+`"`, limit)
	if err != nil {
		return nil, fmt.Errorf("bot feed: %w", err)
	}
	type ref struct {
		seq int64
		id  string
	}
	var refs []ref
	for rows.Next() {
		var r ref
		if err := rows.Scan(&r.seq, &r.id); err != nil {
			rows.Close()
			return nil, err
		}
		refs = append(refs, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]BotFeedRow, 0, len(refs))
	for _, r := range refs {
		m, ok, err := s.MessageByID(ctx, r.id)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, BotFeedRow{Seq: r.seq, Message: m})
		}
	}
	return out, nil
}

// AccountFeedHead is the highest feed seq seen through account (0 for none).
func (s *Store) AccountFeedHead(ctx context.Context, account string) (int64, error) {
	var head int64
	err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed WHERE account_id = ?`, account).Scan(&head)
	return head, err
}

// SightingSeq is the feed seq of an event's sighting through account.
func (s *Store) SightingSeq(ctx context.Context, eventID, account string) (int64, bool, error) {
	var seq int64
	err := s.roDB.QueryRowContext(ctx, `SELECT seq FROM event_feed WHERE event_id = ? AND account_id = ?`, eventID, account).Scan(&seq)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return seq, true, nil
}

// BotInboxAfter lists the archived bot inbox table's entries after seq after
// (event id, arrival), oldest first: what a reader with a cursor kept from the
// retired table had not read yet. None when there is no archive.
func (s *Store) BotInboxAfter(ctx context.Context, platform string, after int64, limit int) ([]BotInboxRef, error) {
	if ok, err := s.botInboxArchived(ctx); err != nil || !ok {
		return nil, err
	}
	rows, err := s.roDB.QueryContext(ctx,
		`SELECT event_id, received_at FROM `+botInboxArchive+` WHERE platform = ? AND seq > ? ORDER BY seq LIMIT ?`, platform, after, limit)
	if err != nil {
		return nil, fmt.Errorf("bot inbox: after: %w", err)
	}
	defer rows.Close()
	var out []BotInboxRef
	for rows.Next() {
		var r BotInboxRef
		var at string
		if err := rows.Scan(&r.EventID, &at); err != nil {
			return nil, err
		}
		r.ReceivedAt, _ = time.Parse(time.RFC3339Nano, at)
		out = append(out, r)
	}
	return out, rows.Err()
}

// BotInboxRef is a bot inbox entry's event and arrival.
type BotInboxRef struct {
	EventID    string
	ReceivedAt time.Time
}

// AccountChatMessages returns the messages account saw in chatID since since
// from any of senders (platform user ids), newest first, at most limit.
func (s *Store) AccountChatMessages(ctx context.Context, account, chatID string, senders []string, since time.Time, limit int) ([]event.Message, error) {
	if len(senders) == 0 {
		return nil, nil
	}
	args := []any{account, chatID, since.UTC().Format(time.RFC3339Nano)}
	marks := make([]byte, 0, 2*len(senders))
	for i, sd := range senders {
		if i > 0 {
			marks = append(marks, ',')
		}
		marks = append(marks, '?')
		args = append(args, sd)
	}
	args = append(args, limit)
	rows, err := s.roDB.QueryContext(ctx, `
		SELECT m.id FROM event_feed f JOIN messages m ON m.id = f.event_id
		WHERE f.account_id = ? AND f.chat_id = ? AND m.ts >= ? AND m.sender_id IN (`+string(marks)+`)
		  AND m.kind NOT IN ('reaction', 'edit', 'delete', 'system')
		ORDER BY f.seq DESC LIMIT ?`, args...)
	if err != nil {
		return nil, fmt.Errorf("account chat messages: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	out := make([]event.Message, 0, len(ids))
	for _, id := range ids {
		if m, ok, err := s.MessageByID(ctx, id); err != nil {
			return nil, err
		} else if ok {
			out = append(out, m)
		}
	}
	return out, nil
}
