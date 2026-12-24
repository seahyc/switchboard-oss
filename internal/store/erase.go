package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// ErasedText replaces the text of an erased message.
const ErasedText = "[erased]"

var ErrMessageNotFound = errors.New("no such message in the archive")

// EraseOptions selects the message EraseMessage blanks. It is a dry run unless
// Apply is set.
type EraseOptions struct {
	ID    string `json:"id"`
	Apply bool   `json:"apply"`
}

// EraseReport counts what holds the message's text. It never carries the text.
type EraseReport struct {
	ID          string `json:"id"`
	ChatID      string `json:"chat_id"`
	TextLength  int    `json:"text_length"`
	Events      int    `json:"events"`
	Revisions   int    `json:"revisions"`
	Attachments int    `json:"attachments"`
	Applied     bool   `json:"applied"`
}

// EraseMessage removes one message's text and raw payload from the archive: the
// message row, its log event, the events of its edits, its revisions, both
// search indexes and the chat's last-message preview. The rows stay, so the
// message's place in the chat, its sender and its time survive, and a later
// backfill finds the event already stored and cannot bring the text back.
//
// Attachments and other messages that quote the text are not touched.
func (s *Store) EraseMessage(ctx context.Context, opts EraseOptions) (EraseReport, error) {
	rep := EraseReport{ID: opts.ID}
	if opts.ID == "" {
		return rep, errors.New("erase message: empty message id")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return rep, fmt.Errorf("erase message: %w", err)
	}
	defer tx.Rollback()

	var text, body string
	err = tx.QueryRowContext(ctx, `SELECT chat_id, text, body FROM messages WHERE id=?`, opts.ID).Scan(&rep.ChatID, &text, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return rep, ErrMessageNotFound
	}
	if err != nil {
		return rep, fmt.Errorf("erase message: %w", err)
	}
	rep.TextLength = len([]rune(text))
	var m event.Message
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return rep, fmt.Errorf("erase message: read row: %w", err)
	}
	rep.Attachments = len(m.Attachments)

	// The message's own event, and the event behind each recorded edit.
	seqs, err := queryInts(ctx, tx, `SELECT seq FROM event_log WHERE id=?1
		UNION SELECT source_seq FROM message_revisions WHERE id=?1 AND source_seq IS NOT NULL`, opts.ID)
	if err != nil {
		return rep, fmt.Errorf("erase message: list events: %w", err)
	}
	revisions, err := queryInts(ctx, tx, `SELECT revision FROM message_revisions WHERE id=?`, opts.ID)
	if err != nil {
		return rep, fmt.Errorf("erase message: list revisions: %w", err)
	}
	rep.Events, rep.Revisions = len(seqs), len(revisions)
	if !opts.Apply {
		return rep, nil
	}

	texts := map[string]bool{text: true} // every wording the message has had
	for _, seq := range seqs {
		var old string
		if err := tx.QueryRowContext(ctx, `SELECT sb_body(body, body_z) FROM event_log WHERE seq=?`, seq).Scan(&old); err != nil {
			return rep, fmt.Errorf("erase message: read event %d: %w", seq, err)
		}
		was, blank, err := blankBody(old)
		if err != nil {
			return rep, fmt.Errorf("erase message: event %d: %w", seq, err)
		}
		texts[was] = true
		z, err := s.encodeLogBody(blank)
		if err != nil {
			return rep, fmt.Errorf("erase message: event %d: %w", seq, err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE event_log SET body='', body_z=? WHERE seq=?`, z, seq); err != nil {
			return rep, fmt.Errorf("erase message: event %d: %w", seq, err)
		}
	}
	for _, revision := range revisions {
		var old string
		if err := tx.QueryRowContext(ctx, `SELECT body FROM message_revisions WHERE revision=?`, revision).Scan(&old); err != nil {
			return rep, fmt.Errorf("erase message: read revision: %w", err)
		}
		was, blank, err := blankBody(old)
		if err != nil {
			return rep, fmt.Errorf("erase message: revision: %w", err)
		}
		texts[was] = true
		if _, err := tx.ExecContext(ctx, `UPDATE message_revisions SET body=? WHERE revision=?`, string(blank), revision); err != nil {
			return rep, fmt.Errorf("erase message: revision: %w", err)
		}
	}
	_, blank, err := blankBody(body)
	if err != nil {
		return rep, fmt.Errorf("erase message: %w", err)
	}
	// The trigger on messages.text refreshes the grep index.
	if _, err := tx.ExecContext(ctx, `UPDATE messages SET text=?, body=?, raw_z=NULL WHERE id=?`, ErasedText, string(blank), opts.ID); err != nil {
		return rep, fmt.Errorf("erase message: %w", err)
	}
	for old := range texts {
		if err := deleteOrphanTrigrams(ctx, tx, old); err != nil {
			return rep, fmt.Errorf("erase message: grep index: %w", err)
		}
	}
	if err := deleteFTS(ctx, tx, opts.ID); err != nil {
		return rep, fmt.Errorf("erase message: %w", err)
	}
	if text != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE chats SET last_text=? WHERE chat_id=? AND last_text=?`, ErasedText, rep.ChatID, text); err != nil {
			return rep, fmt.Errorf("erase message: chat preview: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return rep, fmt.Errorf("erase message: commit: %w", err)
	}
	rep.Applied = true
	// The old pages stay in the write-ahead log until it is folded in. The erase
	// itself is committed, so a busy checkpoint is not a failure.
	_, _ = s.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
	return rep, nil
}

// blankBody returns a stored message's text, and its JSON without that text and
// the raw payload.
func blankBody(body string) (text string, blank []byte, err error) {
	var m event.Message
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return "", nil, err
	}
	text, m.Text = m.Text, ErasedText
	blank, err = stripRaw(m)
	return text, blank, err
}

// deleteOrphanTrigrams removes the grep-index entries for text whose message row
// is gone. An edit replaces the row under a new rowid and leaves the old wording
// indexed under the old one (see grepIndexSchema).
func deleteOrphanTrigrams(ctx context.Context, tx *sql.Tx, text string) error {
	if len([]rune(text)) < 3 { // shorter than a trigram: never indexed
		return nil
	}
	phrase := `"` + strings.ReplaceAll(text, `"`, `""`) + `"`
	rowids, err := queryInts(ctx, tx, `SELECT rowid FROM messages_trgm WHERE messages_trgm MATCH ?`, phrase)
	if err != nil {
		return err
	}
	for _, rowid := range rowids {
		if _, err := tx.ExecContext(ctx, `DELETE FROM messages_trgm WHERE rowid=?1 AND NOT EXISTS (SELECT 1 FROM messages WHERE rowid=?1)`, rowid); err != nil {
			return err
		}
	}
	return nil
}

func queryInts(ctx context.Context, tx *sql.Tx, query string, arg any) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, query, arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}
