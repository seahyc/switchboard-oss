package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// Moving a session's work to another session (docs/CONVERSATIONS.md, "Moving a
// session's work").

// ConversationMove is one such move of an account's work: who asked, from
// whom to whom, and what moved.
type ConversationMove struct {
	// ID is the move's record; 0 for a dry run, or when there was nothing.
	ID         int64  `json:"move"`
	Account    string `json:"-"`
	From       string `json:"-"`
	FromTarget string `json:"-"`
	To         string `json:"-"`
	ToTarget   string `json:"-"`
	By         string `json:"-"`

	Holds    []MovedHold    `json:"holds"`
	Promises []MovedPromise `json:"promises"`
	Posts    int            `json:"posts"`
	// Waiting counts Turns, the messages of the moved holds still waiting.
	Waiting int           `json:"waiting"`
	Turns   []WaitingTurn `json:"-"`
}

// MovedHold is a hold as a move lists it.
type MovedHold struct {
	ID     int64  `json:"id"`
	ChatID string `json:"chat_id"`
	RootID string `json:"root_id,omitempty"`
	Topic  string `json:"topic"`
	Until  string `json:"until"`
}

// MovedPromise is a promise as a move lists it.
type MovedPromise struct {
	ID   int64  `json:"id"`
	What string `json:"what"`
	Due  string `json:"due"`
}

// WaitingTurn is a message waiting for an answer under a hold.
type WaitingTurn struct {
	HoldID    int64
	MessageID string
}

// MoveConversations gives the open promises, active holds and posts that
// m.From has on m.FromTarget to m.To on m.ToTarget, and records the move, in
// one transaction. A title, if given, renames the moved holds. A dry run only
// lists them.
func (s *Store) MoveConversations(ctx context.Context, m ConversationMove, title string, dryRun bool, now time.Time) (ConversationMove, error) {
	m.ID, m.Holds, m.Promises, m.Turns = 0, []MovedHold{}, []MovedPromise{}, nil
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return m, err
	}
	defer func() { _ = tx.Rollback() }()

	const mine = ` WHERE account = ? AND session = ? AND target = ?`
	const holds = mine + ` AND released_at = '' AND until > ?`
	const promises = mine + ` AND state = ?`
	from := []any{m.Account, m.From, m.FromTarget}
	holdArgs := append(from[:3:3], stamp(now))
	promiseArgs := append(from[:3:3], PromiseOpen)

	if err := eachRow(ctx, tx, func(rows *sql.Rows) error {
		var h MovedHold
		err := rows.Scan(&h.ID, &h.ChatID, &h.RootID, &h.Topic, &h.Until)
		m.Holds = append(m.Holds, h)
		return err
	}, `SELECT id, chat_id, root_id, topic, until FROM conversation_holds`+holds+` ORDER BY id`, holdArgs...); err != nil {
		return m, fmt.Errorf("move: holds: %w", err)
	}
	for _, h := range m.Holds {
		if err := eachRow(ctx, tx, func(rows *sql.Rows) error {
			t := WaitingTurn{HoldID: h.ID}
			err := rows.Scan(&t.MessageID)
			m.Turns = append(m.Turns, t)
			return err
		}, `SELECT message_id FROM conversation_turns WHERE hold_id = ? AND state = ? ORDER BY ts`, h.ID, TurnWaiting); err != nil {
			return m, fmt.Errorf("move: turns: %w", err)
		}
	}
	m.Waiting = len(m.Turns)
	if err := eachRow(ctx, tx, func(rows *sql.Rows) error {
		var p MovedPromise
		err := rows.Scan(&p.ID, &p.What, &p.Due)
		m.Promises = append(m.Promises, p)
		return err
	}, `SELECT id, what, due FROM conversation_promises`+promises+` ORDER BY id`, promiseArgs...); err != nil {
		return m, fmt.Errorf("move: promises: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM conversation_posts`+mine, from...).Scan(&m.Posts); err != nil {
		return m, fmt.Errorf("move: posts: %w", err)
	}
	if dryRun || len(m.Holds)+len(m.Promises)+m.Posts == 0 {
		return m, nil
	}

	to := []any{m.To, m.ToTarget}
	if _, err := tx.ExecContext(ctx, `UPDATE conversation_holds SET session = ?, target = ?, title = COALESCE(NULLIF(?, ''), title)`+holds,
		append(append(to[:2:2], title), holdArgs...)...); err != nil {
		return m, fmt.Errorf("move: holds: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE conversation_promises SET session = ?, target = ?, updated_at = ?`+promises,
		append(append(to[:2:2], stamp(now)), promiseArgs...)...); err != nil {
		return m, fmt.Errorf("move: promises: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE conversation_posts SET session = ?, target = ?`+mine, append(to[:2:2], from...)...); err != nil {
		return m, fmt.Errorf("move: posts: %w", err)
	}
	movedHolds, _ := json.Marshal(m.Holds)
	movedPromises, _ := json.Marshal(m.Promises)
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO conversation_moves(at, account, from_session, from_target, to_session, to_target, by, holds, promises, posts)
		 VALUES (?,?,?,?,?,?,?,?,?,?) RETURNING id`,
		stamp(now), m.Account, m.From, m.FromTarget, m.To, m.ToTarget, m.By, string(movedHolds), string(movedPromises), m.Posts).Scan(&m.ID); err != nil {
		return m, fmt.Errorf("move: record: %w", err)
	}
	if err := tx.Commit(); err != nil {
		m.ID = 0
		return m, fmt.Errorf("move: %w", err)
	}
	return m, nil
}

func eachRow(ctx context.Context, tx *sql.Tx, scan func(*sql.Rows) error, q string, args ...any) error {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}
