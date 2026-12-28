package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Promises: what an agent said, as a bot account, that it would do later
// (docs/CONVERSATIONS.md, "Promises"). Each is kept with the message that made
// it, who owes it and when. The owner's own scheduler wakes it at the due
// time; the daemon is the safety net. If the promise is still open a little
// after the due time it wakes the owner's target, and later the fallback
// target too. A promise ends only when its owner says it was kept, moved or
// dropped. Whether a message promised something is for the
// owner to decide; the record and the timer are code.
const promiseSchema = `
CREATE TABLE IF NOT EXISTS conversation_promises (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    account    TEXT NOT NULL,
    chat_id    TEXT NOT NULL,
    root_id    TEXT NOT NULL,
    message_id TEXT NOT NULL,
    target     TEXT NOT NULL,
    session    TEXT NOT NULL,
    what       TEXT NOT NULL,
    due        TEXT NOT NULL,
    state      TEXT NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    reminded   INTEGER NOT NULL DEFAULT 0,
    next_wake  TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conversation_promises_wake ON conversation_promises(state, next_wake);
`

// States of a promise.
const (
	PromiseOpen    = "open"
	PromiseDone    = "done"    // kept
	PromiseDropped = "dropped" // no longer owed, with a reason
)

// PromiseGrace is how long after the due time the daemon first wakes the owner
// of a promise still open: its own scheduler had that long. PromiseAgain is how
// long after that first wake was sent it wakes it, and the fallback, a second
// time (counted from the wake, so a promise found late is not woken twice at
// once).
const (
	PromiseGrace = 10 * time.Minute
	PromiseAgain = 30 * time.Minute
)

// ErrNoPromise: no such promise, or not one the caller may see.
var ErrNoPromise = errors.New("no such promise")

// Promise is one thing an agent said it would do.
type Promise struct {
	ID        int64  `json:"id"`
	Account   string `json:"account"`
	ChatID    string `json:"chat_id"`
	RootID    string `json:"root_id,omitempty"`
	MessageID string `json:"message_id"`
	Target    string `json:"target"`
	Session   string `json:"session"`
	What      string `json:"what"`
	Due       string `json:"due"`
	// DueAssumed: no due time was stated (or it could not be read), so Due is
	// the default, the end of the next working day.
	DueAssumed bool   `json:"due_assumed,omitempty"`
	State      string `json:"state"`
	Reason     string `json:"reason,omitempty"`
	// Reminded is how many times the owner was woken for it.
	Reminded  int    `json:"reminded"`
	NextWake  string `json:"next_wake,omitempty"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

// dueStamp is a fixed-width time, so stored times compare as text.
func dueStamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

const promiseColumns = `id, account, chat_id, root_id, message_id, target, session, what, due, due_assumed, state, reason, reminded, next_wake, created_at, updated_at`

func scanPromise(row interface{ Scan(...any) error }) (Promise, error) {
	var p Promise
	err := row.Scan(&p.ID, &p.Account, &p.ChatID, &p.RootID, &p.MessageID, &p.Target, &p.Session, &p.What, &p.Due, &p.DueAssumed, &p.State,
		&p.Reason, &p.Reminded, &p.NextWake, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}

// PromiseEndOfDay is the hour of the default due time.
const PromiseEndOfDay = 18

// SetPromiseZone sets where the default due time is meant (UTC until set).
// Call it before the store is used.
func (s *Store) SetPromiseZone(z *time.Location) { s.promiseZone = z }

// EndOfNextWorkingDay is the default due time: PromiseEndOfDay on the next
// weekday after t, in t's zone.
func EndOfNextWorkingDay(t time.Time) time.Time {
	day := t.AddDate(0, 0, 1)
	for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
		day = day.AddDate(0, 0, 1)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), PromiseEndOfDay, 0, 0, 0, t.Location())
}

// promiseDue keeps a due time no earlier than the message that set it (sent):
// one before it is never right, so it becomes the default, assumed.
func (s *Store) promiseDue(due, sent time.Time, assumed bool) (time.Time, bool) {
	if !due.Before(sent) {
		return due, assumed
	}
	z := s.promiseZone
	if z == nil {
		z = time.UTC
	}
	return EndOfNextWorkingDay(sent.In(z)), true
}

// messageTime is when an archived message was sent (or, not archived yet,
// now: the time the promise is added).
func (s *Store) messageTime(ctx context.Context, id string, now time.Time) time.Time {
	var ts string
	if s.roDB.QueryRowContext(ctx, `SELECT ts FROM messages WHERE id = ?`, id).Scan(&ts) == nil {
		if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			return t
		}
	}
	return now
}

// AddPromise records an open promise due at due. The same message promising
// the same thing to the same owner is recorded once. A due time before the
// message was sent becomes the default, marked assumed.
func (s *Store) AddPromise(ctx context.Context, p Promise, due, now time.Time) (Promise, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+promiseColumns+` FROM conversation_promises
		WHERE account = ? AND message_id = ? AND session = ? AND what = ? AND state = ?`, p.Account, p.MessageID, p.Session, p.What, PromiseOpen)
	if old, err := scanPromise(row); err == nil {
		return old, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return Promise{}, fmt.Errorf("promise: %w", err)
	}
	due, p.DueAssumed = s.promiseDue(due, s.messageTime(ctx, p.MessageID, now), p.DueAssumed)
	res, err := s.db.ExecContext(ctx, `INSERT INTO conversation_promises
		(account, chat_id, root_id, message_id, target, session, what, due, due_assumed, state, next_wake, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, p.Account, p.ChatID, p.RootID, p.MessageID, p.Target, p.Session, p.What,
		dueStamp(due), p.DueAssumed, PromiseOpen, dueStamp(due.Add(PromiseGrace)), stamp(now), stamp(now))
	if err != nil {
		return Promise{}, fmt.Errorf("promise: %w", err)
	}
	id, _ := res.LastInsertId()
	out, _, err := s.PromiseByID(ctx, id)
	return out, err
}

// PromiseByID reads one promise.
func (s *Store) PromiseByID(ctx context.Context, id int64) (Promise, bool, error) {
	p, err := scanPromise(s.db.QueryRowContext(ctx, `SELECT `+promiseColumns+` FROM conversation_promises WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Promise{}, false, nil
	}
	if err != nil {
		return Promise{}, false, fmt.Errorf("promise %d: %w", id, err)
	}
	return p, true, nil
}

// Promises lists an account's promises (every account's with account ""),
// open ones only unless all, soonest due first.
func (s *Store) Promises(ctx context.Context, account string, all bool) ([]Promise, error) {
	q := `SELECT ` + promiseColumns + ` FROM conversation_promises WHERE (? = '' OR account = ?)`
	args := []any{account, account}
	if !all {
		q += ` AND state = ?`
		args = append(args, PromiseOpen)
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY state = 'open' DESC, due, id LIMIT 500`, args...)
	if err != nil {
		return nil, fmt.Errorf("promises: %w", err)
	}
	defer rows.Close()
	out := []Promise{}
	for rows.Next() {
		p, err := scanPromise(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// EndPromise marks an open promise kept (done) or dropped, with the reason.
func (s *Store) EndPromise(ctx context.Context, id int64, state, reason string, now time.Time) error {
	if state != PromiseDone && state != PromiseDropped {
		return fmt.Errorf("a promise ends %q or %q", PromiseDone, PromiseDropped)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE conversation_promises SET state = ?, reason = ?, next_wake = '', updated_at = ?
		WHERE id = ? AND state = ?`, state, reason, stamp(now), id, PromiseOpen)
	return oneChanged(res, err, id)
}

// MovePromise gives an open promise a new due time; it wakes its owner as if
// new. A move read from a message sent at sent cannot go before it: that
// becomes the default, marked assumed. With sent zero (the owner moved it
// itself) the time is kept as given, so "now" or a past time wakes at once.
func (s *Store) MovePromise(ctx context.Context, id int64, due time.Time, reason string, sent, now time.Time) error {
	assumed := false
	if !sent.IsZero() {
		due, assumed = s.promiseDue(due, sent, false)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE conversation_promises SET due = ?, due_assumed = ?, next_wake = ?, reminded = 0, reason = ?, updated_at = ?
		WHERE id = ? AND state = ?`, dueStamp(due), assumed, dueStamp(due.Add(PromiseGrace)), reason, stamp(now), id, PromiseOpen)
	return oneChanged(res, err, id)
}

func oneChanged(res sql.Result, err error, id int64) error {
	if err != nil {
		return fmt.Errorf("promise %d: %w", id, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w (%d), or it is not open", ErrNoPromise, id)
	}
	return nil
}

// DuePromises are the open promises whose owner is to be woken now.
func (s *Store) DuePromises(ctx context.Context, now time.Time) ([]Promise, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+promiseColumns+` FROM conversation_promises
		WHERE state = ? AND next_wake != '' AND next_wake <= ? ORDER BY next_wake LIMIT 100`, PromiseOpen, dueStamp(now))
	if err != nil {
		return nil, fmt.Errorf("due promises: %w", err)
	}
	defer rows.Close()
	var out []Promise
	for rows.Next() {
		p, err := scanPromise(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// PromiseWoken records that the owner was woken for p at now: next
// PromiseAgain later, then no more until it is moved.
func (s *Store) PromiseWoken(ctx context.Context, p Promise, now time.Time) error {
	next := ""
	if p.Reminded == 0 {
		next = dueStamp(now.Add(PromiseAgain))
	}
	_, err := s.db.ExecContext(ctx, `UPDATE conversation_promises SET reminded = reminded + 1, next_wake = ?, updated_at = ?
		WHERE id = ? AND state = ? AND reminded = ?`, next, stamp(now), p.ID, PromiseOpen, p.Reminded)
	return err
}

func (s *Store) messageRows(ctx context.Context, q string, args ...any) ([]event.Message, []int64, error) {
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []event.Message
	var seqs []int64
	for rows.Next() {
		var body string
		var seq int64
		if err := rows.Scan(&seq, &body); err != nil {
			return nil, nil, err
		}
		var m event.Message
		if err := json.Unmarshal([]byte(body), &m); err == nil {
			out, seqs = append(out, m), append(seqs, seq)
		}
	}
	return out, seqs, rows.Err()
}

// MessageSeq is where the archive's newest message is: what SentBy and
// ChatSince read after.
func (s *Store) MessageSeq(ctx context.Context) (int64, error) {
	var n sql.NullInt64
	err := s.roDB.QueryRowContext(ctx, `SELECT MAX(rowid) FROM messages`).Scan(&n)
	return n.Int64, err
}

// SentBy are the text messages the senders sent that reached the archive after
// seq (in the order they reached it), with where each is.
func (s *Store) SentBy(ctx context.Context, senders []string, after int64, limit int) ([]event.Message, []int64, error) {
	if len(senders) == 0 {
		return nil, nil, nil
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(senders)), ",")
	args := []any{}
	for _, v := range senders {
		args = append(args, v)
	}
	args = append(args, after, limit)
	return s.messageRows(ctx, `SELECT rowid, body FROM messages WHERE sender_id IN (`+marks+`) AND deleted = 0
		AND kind IN ('text', 'post') AND rowid > ? ORDER BY rowid LIMIT ?`, args...)
}

// ChatSince are a chat's text messages that reached the archive after seq.
func (s *Store) ChatSince(ctx context.Context, chatID string, after int64, limit int) ([]event.Message, []int64, error) {
	return s.messageRows(ctx, `SELECT rowid, body FROM messages WHERE chat_id = ? AND deleted = 0 AND kind IN ('text', 'post')
		AND rowid > ? ORDER BY rowid LIMIT ?`, chatID, after, limit)
}

// HasPromise reports whether any promise, in any state, came from the message.
func (s *Store) HasPromise(ctx context.Context, messageID string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM conversation_promises WHERE message_id = ?`, messageID).Scan(&n)
	return n > 0, err
}

// PostOf is the session's record of a message it sent as the account.
func (s *Store) PostOf(ctx context.Context, messageID string) (ConversationPost, bool, error) {
	var p ConversationPost
	err := s.db.QueryRowContext(ctx, `SELECT message_id, account, chat_id, root_id, target, session, title, about, at
		FROM conversation_posts WHERE message_id = ?`, messageID).Scan(&p.MessageID, &p.Account, &p.ChatID, &p.RootID,
		&p.Target, &p.Session, &p.Title, &p.About, &p.At)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	return p, err == nil, err
}

// PromiseCheckedSeq is how far in the archive a promise's chat was read for
// what settles it (0: not yet).
func (s *Store) PromiseCheckedSeq(ctx context.Context, id int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT checked_seq FROM conversation_promises WHERE id = ?`, id).Scan(&n)
	return n, err
}

// PromiseChecked records that.
func (s *Store) PromiseChecked(ctx context.Context, id, seq int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE conversation_promises SET checked_seq = ? WHERE id = ?`, seq, id)
	return err
}

// MessageSeqOf is where a message is in the archive (0: not there).
func (s *Store) MessageSeqOf(ctx context.Context, id string) (int64, error) {
	var n int64
	err := s.roDB.QueryRowContext(ctx, `SELECT rowid FROM messages WHERE id = ?`, id).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return n, err
}
