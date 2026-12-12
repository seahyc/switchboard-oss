package store

import (
	"context"
	"slices"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// ThreadBefore returns up to limit of the latest messages of a thread in
// chatID stored with a time in [since, before), oldest first: those with the
// platform's threadID (when given), the root itself, and replies to the root.
// The time range keeps the read to the thread's span of the chat's index.
func (s *Store) ThreadBefore(ctx context.Context, chatID, threadID, rootID string, since, before time.Time, limit int) ([]event.Message, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	msgs, err := s.scanMessages(ctx, `SELECT body FROM messages
		WHERE chat_id = ? AND ts >= ? AND ts < ? AND deleted = 0
		  AND kind NOT IN (?, ?, ?)
		  AND ((? != '' AND thread_id = ?) OR (? != '' AND (id = ? OR reply_to = ?)))
		ORDER BY ts DESC LIMIT ?`,
		chatID, since.UTC().Format(time.RFC3339Nano), before.UTC().Format(time.RFC3339Nano),
		event.KindReaction, event.KindDelete, event.KindSystem,
		threadID, threadID, rootID, rootID, rootID, limit)
	if err != nil {
		return nil, err
	}
	slices.Reverse(msgs)
	return msgs, nil
}
