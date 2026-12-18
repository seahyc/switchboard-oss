package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// DocLinkedInChat reports whether a document was linked in chatID: its link
// was extracted from a message there, or the message text carries its token
// (the extractor reads links a moment later). It is the boundary for reading a
// document as the bot account: the bot only reads documents people shared in
// the chat it is answering in.
func (s *Store) DocLinkedInChat(ctx context.Context, chatID, ref, token string) (bool, error) {
	if chatID == "" || ref == "" || token == "" {
		return false, fmt.Errorf("doc link check needs a chat, a ref and a token")
	}
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM media_text WHERE chat_id = ? AND ref = ? LIMIT 1`, chatID, ref).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT 1 FROM messages
		WHERE chat_id = ? AND deleted = 0 AND instr(text, ?) > 0 LIMIT 1`, chatID, token).Scan(&one)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, err
}
