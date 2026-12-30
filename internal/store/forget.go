package store

import (
	"context"
	"fmt"
	"time"
)

// ForgetBefore deletes a platform's messages from before cutoff for good: the rows, their
// events, both search indexes, decisions about them, and the summary of a chat that has none
// left. Unlike PurgeChat it leaves the chat open for new messages. It is for a platform whose
// messages have no attachments and no edits, such as text messages.
func (s *Store) ForgetBefore(ctx context.Context, platform string, cutoff time.Time) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("forget: %w", err)
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id, chat_id FROM messages WHERE platform=? AND ts<?`,
		platform, cutoff.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("forget: list: %w", err)
	}
	var ids []string
	chats := map[string]bool{}
	for rows.Next() {
		var id, chat string
		if err := rows.Scan(&id, &chat); err != nil {
			rows.Close()
			return 0, fmt.Errorf("forget: list: %w", err)
		}
		ids = append(ids, id)
		chats[chat] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("forget: list: %w", err)
	}
	if len(ids) == 0 {
		return 0, nil
	}
	for _, id := range ids {
		if err := deleteFTS(ctx, tx, id); err != nil {
			return 0, fmt.Errorf("forget: %w", err)
		}
		for _, q := range []string{
			`DELETE FROM message_revisions WHERE id=?`, `DELETE FROM messages WHERE id=?`, `DELETE FROM event_log WHERE id=?`,
			`DELETE FROM event_feed WHERE event_id=?`, `DELETE FROM watch_outcomes WHERE event_id=?`,
		} {
			if _, err := tx.ExecContext(ctx, q, id); err != nil {
				return 0, fmt.Errorf("forget: %w", err)
			}
		}
	}
	for chat := range chats {
		for _, table := range []string{"chats", "chat_accounts", "cursors"} {
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE chat_id=?1 AND NOT EXISTS (SELECT 1 FROM messages WHERE chat_id=?1)`, chat); err != nil {
				return 0, fmt.Errorf("forget: %w", err)
			}
		}
	}
	// A full-text index keeps the words of a deleted row until its segments are merged.
	for _, index := range []string{"messages_fts", "messages_trgm"} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO `+index+`(`+index+`) VALUES ('optimize')`); err != nil {
			return 0, fmt.Errorf("forget: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("forget: %w", err)
	}
	// The old pages stay in the write-ahead log until it is folded in; a busy one is folded in later.
	_, _ = s.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
	return len(ids), nil
}

// HasText tells whether an account already holds a message with exactly this text sent between from and to.
func (s *Store) HasText(ctx context.Context, platform, account, text string, from, to time.Time) (bool, error) {
	var has bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM messages WHERE platform=? AND account_id=? AND text=? AND ts BETWEEN ? AND ?)`,
		platform, account, text, from.UTC().Format(time.RFC3339Nano), to.UTC().Format(time.RFC3339Nano)).Scan(&has)
	return has, err
}
