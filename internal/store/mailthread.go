package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// MailThread returns the stored emails of eventID's thread, oldest first, from
// every mailbox: the thread is the Message-ID it started with (mail_threads),
// not a mailbox's own thread id. ok is false when eventID is not a stored email.
func (s *Store) MailThread(ctx context.Context, eventID string, limit int) (msgs []event.Message, ok bool, err error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var root string
	err = s.roDB.QueryRowContext(ctx, `SELECT root FROM mail_threads WHERE event_id = ?`, eventID).Scan(&root)
	if errors.Is(err, sql.ErrNoRows) {
		// A sighting's id, or an email stored before threads were recorded:
		// follow its Message-ID to the event that holds it.
		var owner string
		if e := s.roDB.QueryRowContext(ctx, `SELECT event_id FROM email_keys WHERE key = ?`, emailKey(eventID)).Scan(&owner); e == nil && owner != eventID {
			return s.MailThread(ctx, owner, limit)
		}
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	rows, err := s.roDB.QueryContext(ctx,
		`SELECT m.body FROM mail_threads t JOIN messages m ON m.id = t.event_id
		 WHERE t.root = ? ORDER BY m.ts, m.id LIMIT ?`, root, limit)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return nil, false, err
		}
		var m event.Message
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			return nil, false, err
		}
		msgs = append(msgs, m)
	}
	return msgs, true, rows.Err()
}
