package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Conversations: which of a bot account's agents answers what
// (docs/CONVERSATIONS.md).
//
// Several agents may speak as one bot account: its own runtime, and work
// sessions elsewhere that post through the same app. Two records keep them
// telling one story, on any platform:
//
//   - a post says which session sent a message, so the runtime knows what was
//     said in its name and where the work behind it lives;
//   - a hold gives one conversation (a chat, or the thread under one message)
//     to one session until it is released or runs out. Messages in it go to
//     that session's target as wakes. Each is a turn: waiting, then answered,
//     or passed back to the runtime when no answer came in time.
//
// Whoever a hold does not cover is the runtime's, as before.
const conversationSchema = `
CREATE TABLE IF NOT EXISTS conversation_posts (
    message_id TEXT PRIMARY KEY,
    account    TEXT NOT NULL,
    chat_id    TEXT NOT NULL,
    root_id    TEXT NOT NULL,
    target     TEXT NOT NULL,
    session    TEXT NOT NULL,
    title      TEXT NOT NULL,
    about      TEXT NOT NULL,
    at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conversation_posts_chat ON conversation_posts(account, chat_id, at);
CREATE TABLE IF NOT EXISTS conversation_holds (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    account        TEXT NOT NULL,
    chat_id        TEXT NOT NULL,
    root_id        TEXT NOT NULL,
    thread_id      TEXT NOT NULL,
    target         TEXT NOT NULL,
    session        TEXT NOT NULL,
    title          TEXT NOT NULL,
    topic          TEXT NOT NULL,
    approval       TEXT NOT NULL,
    answer_seconds INTEGER NOT NULL,
    since          TEXT NOT NULL,
    until          TEXT NOT NULL,
    feed_seq       INTEGER NOT NULL,
    released_at    TEXT NOT NULL DEFAULT '',
    note           TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_conversation_holds_chat ON conversation_holds(account, chat_id, released_at);
CREATE TABLE IF NOT EXISTS conversation_cursor (
    name TEXT PRIMARY KEY,
    seq  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS conversation_turns (
    hold_id    INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    ts         TEXT NOT NULL,
    at         TEXT NOT NULL,
    state      TEXT NOT NULL,
    PRIMARY KEY (hold_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_conversation_turns_message ON conversation_turns(message_id);
CREATE TABLE IF NOT EXISTS conversation_moves (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    at           TEXT NOT NULL,
    account      TEXT NOT NULL,
    from_session TEXT NOT NULL,
    from_target  TEXT NOT NULL,
    to_session   TEXT NOT NULL,
    to_target    TEXT NOT NULL,
    by           TEXT NOT NULL,
    holds        TEXT NOT NULL,
    promises     TEXT NOT NULL,
    posts        INTEGER NOT NULL
);
`

// States of a message in a held conversation.
const (
	TurnWaiting  = "waiting"  // the holder has it
	TurnAnswered = "answered" // the holder answered, or said it needs no answer
	TurnPassed   = "passed"   // the runtime's: the holder could not, or did not in time
)

// ConversationPost is a message a session sent as the account.
type ConversationPost struct {
	MessageID string `json:"message_id"`
	Account   string `json:"account"`
	ChatID    string `json:"chat_id"`
	RootID    string `json:"root_id,omitempty"`
	Target    string `json:"target"`
	Session   string `json:"session"`
	Title     string `json:"title,omitempty"`
	About     string `json:"about,omitempty"`
	At        string `json:"at"`
}

// ConversationHold is one conversation given to one session.
type ConversationHold struct {
	ID      int64  `json:"id"`
	Account string `json:"account"`
	ChatID  string `json:"chat_id"`
	// RootID is the thread's first message; empty holds the whole chat.
	RootID   string `json:"root_id,omitempty"`
	ThreadID string `json:"thread_id,omitempty"`
	Target   string `json:"target"`
	Session  string `json:"session"`
	Title    string `json:"title,omitempty"`
	Topic    string `json:"topic"`
	// Approval is who allowed it, in the holder's words (a JSON object).
	Approval json.RawMessage `json:"approval"`
	// AnswerSeconds is how long a message waits before it is passed.
	AnswerSeconds int64  `json:"answer_seconds"`
	Since         string `json:"since"`
	Until         string `json:"until"`
	ReleasedAt    string `json:"released_at,omitempty"`
	Note          string `json:"note,omitempty"`

	feedSeq int64
}

// SetCompanions tells the store which other accounts' events a bot account
// sees as its own (connectors.CompanionAccounts): a Lark bot's documents. Its
// conversations cover them too.
func (s *Store) SetCompanions(f func(account string) []string) {
	s.companionsMu.Lock()
	s.companions = f
	s.companionsMu.Unlock()
}

// accounts are the accounts whose feed carries h's conversation, and SQL
// placeholders for them.
func (s *Store) accounts(h ConversationHold) (string, []any) {
	marks, args := "?", []any{h.Account}
	s.companionsMu.Lock()
	f := s.companions
	s.companionsMu.Unlock()
	if f == nil {
		return marks, args
	}
	for _, a := range f(h.Account) {
		if a != "" && a != h.Account {
			marks += ",?"
			args = append(args, a)
		}
	}
	return marks, args
}

// ErrNoHold is returned for a hold that does not exist or has ended.
var ErrNoHold = errors.New("no such conversation hold, or it has ended")

const holdColumns = `id, account, chat_id, root_id, thread_id, target, session, title, topic, approval, answer_seconds, since, until, feed_seq, released_at, note`

func scanHold(row interface{ Scan(...any) error }) (ConversationHold, error) {
	var h ConversationHold
	var approval string
	err := row.Scan(&h.ID, &h.Account, &h.ChatID, &h.RootID, &h.ThreadID, &h.Target, &h.Session, &h.Title, &h.Topic,
		&approval, &h.AnswerSeconds, &h.Since, &h.Until, &h.feedSeq, &h.ReleasedAt, &h.Note)
	h.Approval = json.RawMessage(approval)
	return h, err
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// RecordPost stores who sent a message. The first record of a message stays.
func (s *Store) RecordPost(ctx context.Context, p ConversationPost, now time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO conversation_posts(message_id, account, chat_id, root_id, target, session, title, about, at)
		 VALUES (?,?,?,?,?,?,?,?,?)`,
		p.MessageID, p.Account, p.ChatID, p.RootID, p.Target, p.Session, p.Title, p.About, stamp(now))
	if err != nil {
		return fmt.Errorf("conversation post: %w", err)
	}
	return nil
}

// Posts returns the latest posts of account since, newest first, in chatID
// (every chat when empty).
func (s *Store) Posts(ctx context.Context, account, chatID string, since time.Time, limit int) ([]ConversationPost, error) {
	rows, err := s.roDB.QueryContext(ctx,
		`SELECT message_id, account, chat_id, root_id, target, session, title, about, at FROM conversation_posts
		 WHERE (? = '' OR account = ?) AND (? = '' OR chat_id = ?) AND at >= ? ORDER BY at DESC LIMIT ?`,
		account, account, chatID, chatID, stamp(since), limit)
	if err != nil {
		return nil, fmt.Errorf("conversation posts: %w", err)
	}
	defer rows.Close()
	out := []ConversationPost{}
	for rows.Next() {
		var p ConversationPost
		if err := rows.Scan(&p.MessageID, &p.Account, &p.ChatID, &p.RootID, &p.Target, &p.Session, &p.Title, &p.About, &p.At); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// OpenHold gives a conversation to a session. A hold on the same conversation
// ends: the newest wins, so a session may take a conversation back late.
// Messages from now on are the holder's; of those before, only take (a message
// id, may be empty), which the holder answers without being handed it.
func (s *Store) OpenHold(ctx context.Context, h ConversationHold, take string, now, until time.Time) (ConversationHold, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return h, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx,
		`UPDATE conversation_holds SET released_at = ?, note = ? WHERE account = ? AND chat_id = ? AND root_id = ? AND released_at = ''`,
		stamp(now), "taken by "+h.Session, h.Account, h.ChatID, h.RootID); err != nil {
		return h, fmt.Errorf("hold: end the last: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed`).Scan(&h.feedSeq); err != nil {
		return h, err
	}
	h.Since, h.Until = stamp(now), stamp(until)
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO conversation_holds(account, chat_id, root_id, thread_id, target, session, title, topic, approval, answer_seconds, since, until, feed_seq)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id`,
		h.Account, h.ChatID, h.RootID, h.ThreadID, h.Target, h.Session, h.Title, h.Topic, string(h.Approval),
		h.AnswerSeconds, h.Since, h.Until, h.feedSeq).Scan(&h.ID); err != nil {
		return h, fmt.Errorf("hold: %w", err)
	}
	if take != "" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO conversation_turns(hold_id, message_id, ts, at, state) VALUES (?,?,?,?,?)`,
			h.ID, take, h.Since, h.Since, TurnWaiting); err != nil {
			return h, fmt.Errorf("hold: take: %w", err)
		}
	}
	return h, tx.Commit()
}

// ReleaseHold ends a hold; its waiting messages go back to the runtime.
func (s *Store) ReleaseHold(ctx context.Context, id int64, note string, now time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE conversation_holds SET released_at = ?, note = ? WHERE id = ? AND released_at = ''`, stamp(now), note, id)
	if err != nil {
		return fmt.Errorf("release: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNoHold
	}
	_, err = s.db.ExecContext(ctx, `UPDATE conversation_turns SET state = ? WHERE hold_id = ? AND state = ?`, TurnPassed, id, TurnWaiting)
	return err
}

// HoldByID returns one hold, ended or not.
func (s *Store) HoldByID(ctx context.Context, id int64) (ConversationHold, bool, error) {
	h, err := scanHold(s.db.QueryRowContext(ctx, `SELECT `+holdColumns+` FROM conversation_holds WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return h, false, nil
	}
	return h, err == nil, err
}

// Holds returns account's holds (every account's when empty), newest first:
// the active ones, or with all the last ended ones too.
func (s *Store) Holds(ctx context.Context, account string, all bool, now time.Time) ([]ConversationHold, error) {
	q := `SELECT ` + holdColumns + ` FROM conversation_holds WHERE (? = '' OR account = ?)`
	args := []any{account, account}
	if !all {
		q += ` AND released_at = '' AND until > ?`
		args = append(args, stamp(now))
	}
	// Read through the writer: a hold just opened must be seen at once.
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY id DESC LIMIT 500`, args...)
	if err != nil {
		return nil, fmt.Errorf("holds: %w", err)
	}
	defer rows.Close()
	out := []ConversationHold{}
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// maxReplyChain bounds how far up a chain of replies a hold's root is sought.
const maxReplyChain = 50

// covers reports whether m is in h's conversation: the whole chat, or the
// thread or chain of replies under its root.
func (s *Store) covers(ctx context.Context, h ConversationHold, m event.Message) (bool, error) {
	if m.ChatID != h.ChatID {
		return false, nil
	}
	if h.RootID == "" || m.ID == h.RootID || (h.ThreadID != "" && m.ThreadID == h.ThreadID) {
		return true, nil
	}
	for parent, n := m.ReplyTo, 0; parent != "" && n < maxReplyChain; n++ {
		if parent == h.RootID {
			return true, nil
		}
		err := s.db.QueryRowContext(ctx, `SELECT COALESCE((SELECT reply_to FROM messages WHERE id = ?),
			(SELECT root_id FROM conversation_posts WHERE message_id = ?), '')`, parent, parent).Scan(&parent)
		if err != nil {
			return false, err
		}
	}
	return false, nil
}

// learnThread fills in the platform's thread id, which exists only once
// someone replied to the root.
func (s *Store) learnThread(ctx context.Context, h *ConversationHold) error {
	if h.RootID == "" || h.ThreadID != "" {
		return nil
	}
	err := s.db.QueryRowContext(ctx,
		`SELECT thread_id FROM messages WHERE chat_id = ? AND thread_id != '' AND (id = ? OR reply_to = ?) LIMIT 1`,
		h.ChatID, h.RootID, h.RootID).Scan(&h.ThreadID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `UPDATE conversation_holds SET thread_id = ? WHERE id = ?`, h.ThreadID, h.ID)
	return err
}

// notContent are the event kinds that say nothing by themselves.
const notContent = `'reaction', 'edit', 'delete', 'system'`

// NewHeldMessages returns the messages of h's conversation that reached the
// account since the last call, oldest first, without those bots (the account's
// own sender ids) sent, and remembers how far it read. Only what the account
// itself saw counts: a hold never opens the archive of anyone else. Reactions
// to posts in the conversation (any session's) come apart: nobody waits for an answer to one, so
// they are handed over without a turn.
func (s *Store) NewHeldMessages(ctx context.Context, h ConversationHold, bots []string, now time.Time) (msgs, reactions []event.Message, err error) {
	var head int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed`).Scan(&head); err != nil {
		return nil, nil, err
	}
	if head <= h.feedSeq {
		return nil, nil, nil
	}
	marks, args := s.accounts(h)
	// A reaction may lack its chat (Lark does not say it): it is known by the post it is on.
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT f.event_id, m.kind FROM event_feed f JOIN messages m ON m.id = f.event_id
		 WHERE f.seq > ? AND f.seq <= ? AND f.account_id IN (`+marks+`) AND m.sender_id != ''
		   AND ((m.chat_id = ? AND m.kind NOT IN (`+notContent+`))
		     OR (m.kind = 'reaction' AND m.reply_to IN (SELECT message_id FROM conversation_posts WHERE account = ? AND chat_id = ?)))
		 ORDER BY m.ts`, append(append([]any{h.feedSeq, head}, args...), h.ChatID, h.Account, h.ChatID)...)
	if err != nil {
		return nil, nil, fmt.Errorf("held messages: %w", err)
	}
	type found struct{ id, kind string }
	var ids []found
	for rows.Next() {
		var f found
		if err := rows.Scan(&f.id, &f.kind); err != nil {
			rows.Close()
			return nil, nil, err
		}
		ids = append(ids, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	since, _ := time.Parse(time.RFC3339Nano, h.Since)
	for _, f := range ids {
		m, ok, err := s.MessageByID(ctx, f.id)
		if err != nil {
			return nil, nil, err
		}
		if !ok || isOneOf(m.Sender.PlatformUserID, bots) || m.TS.Before(since) {
			continue
		}
		if f.kind == event.KindReaction {
			// On a post of this conversation (its chat is the post's, whether or not Lark said so).
			at := m
			at.ChatID = h.ChatID
			if over, held, err := s.HoldOver(ctx, h.Account, at, now); err != nil {
				return nil, nil, err
			} else if held && over.ID == h.ID {
				reactions = append(reactions, m)
			}
			continue
		}
		// A thread held on its own is not also the chat's holder's.
		if over, held, err := s.HoldOver(ctx, h.Account, m, now); err != nil {
			return nil, nil, err
		} else if !held || over.ID != h.ID {
			continue
		}
		res, err := s.db.ExecContext(ctx,
			`INSERT OR IGNORE INTO conversation_turns(hold_id, message_id, ts, at, state) VALUES (?,?,?,?,?)`,
			h.ID, m.ID, stamp(m.TS), stamp(now), TurnWaiting)
		if err != nil {
			return nil, nil, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			msgs = append(msgs, m)
		}
	}
	// A crash before the messages are handed over leaves them waiting, and a
	// waiting message is passed to the runtime in the end.
	_, err = s.db.ExecContext(ctx, `UPDATE conversation_holds SET feed_seq = MAX(feed_seq, ?) WHERE id = ?`, head, h.ID)
	return msgs, reactions, err
}

// SetTurn records what became of a waiting message, by its id. It reports
// whether it changed anything: only a waiting message does.
func (s *Store) SetTurn(ctx context.Context, account, messageID, state string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE conversation_turns SET state = ? WHERE message_id = ? AND state = ?
		   AND hold_id IN (SELECT id FROM conversation_holds WHERE account = ?)`, state, messageID, TurnWaiting, account)
	if err != nil {
		return false, fmt.Errorf("turn: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// AnswerTurns marks the waiting messages of h up to ts answered: its holder
// has posted since.
func (s *Store) AnswerTurns(ctx context.Context, h ConversationHold, upTo time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE conversation_turns SET state = ? WHERE hold_id = ? AND state = ? AND ts <= ?`,
		TurnAnswered, h.ID, TurnWaiting, stamp(upTo))
	return err
}

// PassLateTurns passes h's messages that waited longer than its answer time.
func (s *Store) PassLateTurns(ctx context.Context, h ConversationHold, now time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE conversation_turns SET state = ? WHERE hold_id = ? AND state = ? AND at <= ?`,
		TurnPassed, h.ID, TurnWaiting, stamp(now.Add(-time.Duration(h.AnswerSeconds)*time.Second)))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// TurnState is the state of a message under hold id; empty when it has none.
func (s *Store) TurnState(ctx context.Context, id int64, messageID string) (string, error) {
	var state string
	err := s.db.QueryRowContext(ctx, `SELECT state FROM conversation_turns WHERE hold_id = ? AND message_id = ?`, id, messageID).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return state, err
}

// HoldAccountsOn are the accounts with a hold on the chat in the last 60
// days, ended or not (an answer outlives its hold).
func (s *Store) HoldAccountsOn(ctx context.Context, chatID string) ([]string, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT DISTINCT account FROM conversation_holds WHERE chat_id = ? AND since >= ?`,
		chatID, stamp(time.Now().AddDate(0, 0, -maxHoldDaysStore)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// maxHoldDaysStore is the longest a hold lasts.
const maxHoldDaysStore = 60

// Answered reports whether a holder answered the message, under any hold.
func (s *Store) Answered(ctx context.Context, account, messageID string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM conversation_turns t JOIN conversation_holds h ON h.id = t.hold_id
		WHERE t.message_id = ? AND t.state = ? AND h.account = ?)`, messageID, TurnAnswered, account).Scan(&n)
	return n > 0, err
}

// Unread reports whether h's reader has yet to reach a message the account saw.
func (s *Store) Unread(ctx context.Context, h ConversationHold, messageID string) (bool, error) {
	var n int
	marks, args := s.accounts(h)
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM event_feed WHERE event_id = ? AND account_id IN (`+marks+`) AND seq > ?)`,
		append(append([]any{messageID}, args...), h.feedSeq)...).Scan(&n)
	return n > 0, err
}

// PostReaction is a reaction to a session's post that no hold covers.
type PostReaction struct {
	Post     ConversationPost
	Reaction event.Message
}

const postReactionCursor = "post-reactions"

// NewPostReactions returns the reactions, since the last SeenPostReactions, to
// posts a session made after since in a conversation nobody held when the
// reaction came (a held one's go with its hold, NewHeldMessages), and how far
// it read. Like there, only what the account itself saw counts, and never what
// carries no sender (the account's own). The first call starts at the feed's
// end: a backlog is not news.
func (s *Store) NewPostReactions(ctx context.Context, since, now time.Time) ([]PostReaction, int64, error) {
	var head, from int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed`).Scan(&head); err != nil {
		return nil, 0, err
	}
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO conversation_cursor(name, seq) VALUES (?, ?)`, postReactionCursor, head); err != nil {
		return nil, 0, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT seq FROM conversation_cursor WHERE name = ?`, postReactionCursor).Scan(&from); err != nil {
		return nil, 0, err
	}
	if head <= from {
		return nil, head, nil
	}
	// CROSS JOIN: the few new feed rows first, not every reaction there is.
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT m.id, p.message_id, p.account, p.chat_id, p.root_id, p.target, p.session, p.title, p.about, p.at
		 FROM event_feed f CROSS JOIN messages m ON m.id = f.event_id
		 JOIN conversation_posts p ON p.message_id = m.reply_to AND p.account = f.account_id
		 WHERE f.seq > ? AND f.seq <= ? AND m.kind = 'reaction' AND m.sender_id != '' AND p.session != '' AND p.at >= ?
		 ORDER BY m.ts`, from, head, stamp(since))
	if err != nil {
		return nil, 0, fmt.Errorf("post reactions: %w", err)
	}
	var ids []string
	var posts []ConversationPost
	for rows.Next() {
		var id string
		var p ConversationPost
		if err := rows.Scan(&id, &p.MessageID, &p.Account, &p.ChatID, &p.RootID, &p.Target, &p.Session, &p.Title, &p.About, &p.At); err != nil {
			rows.Close()
			return nil, 0, err
		}
		ids, posts = append(ids, id), append(posts, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var out []PostReaction
	for i, id := range ids {
		m, ok, err := s.MessageByID(ctx, id)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			continue
		}
		at := m
		at.ChatID = posts[i].ChatID // Lark does not say a reaction's chat
		h, held, err := s.HoldOver(ctx, posts[i].Account, at, now)
		if err != nil {
			return nil, 0, err
		}
		if held {
			if opened, err := time.Parse(time.RFC3339Nano, h.Since); err != nil || !m.TS.Before(opened) {
				continue
			}
		}
		out = append(out, PostReaction{Post: posts[i], Reaction: m})
	}
	return out, head, nil
}

// SeenPostReactions remembers how far NewPostReactions' reactions were handed over.
func (s *Store) SeenPostReactions(ctx context.Context, seq int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE conversation_cursor SET seq = MAX(seq, ?) WHERE name = ?`, seq, postReactionCursor)
	return err
}

// HoldOver returns the active hold m falls under. A thread's own hold comes
// before one of the whole chat.
func (s *Store) HoldOver(ctx context.Context, account string, m event.Message, now time.Time) (ConversationHold, bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+holdColumns+` FROM conversation_holds
		WHERE account = ? AND chat_id = ? AND released_at = '' AND until > ? ORDER BY root_id = '', id DESC`,
		account, m.ChatID, stamp(now))
	if err != nil {
		return ConversationHold{}, false, fmt.Errorf("hold over: %w", err)
	}
	var holds []ConversationHold
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			rows.Close()
			return ConversationHold{}, false, err
		}
		holds = append(holds, h)
	}
	rows.Close()
	for _, h := range holds {
		if err := s.learnThread(ctx, &h); err != nil {
			return ConversationHold{}, false, err
		}
		if in, err := s.covers(ctx, h, m); err != nil {
			return ConversationHold{}, false, err
		} else if in {
			return h, true, nil
		}
	}
	return ConversationHold{}, false, rows.Err()
}

// ConversationText returns the latest messages of a conversation, oldest
// first: what the account saw, and what was posted as it.
func (s *Store) ConversationText(ctx context.Context, h ConversationHold, bots []string, limit int) ([]event.Message, error) {
	if err := s.learnThread(ctx, &h); err != nil {
		return nil, err
	}
	seen, accts := s.accounts(h)
	args := append([]any{h.ChatID}, accts...)
	marks := "''"
	for _, b := range bots {
		marks += ",?"
		args = append(args, b)
	}
	// A thread's messages are picked out of the chat's latest.
	scan := limit
	if h.RootID != "" {
		scan = 500
	}
	rows, err := s.roDB.QueryContext(ctx, `SELECT m.id FROM messages m WHERE m.chat_id = ?
		  AND (EXISTS (SELECT 1 FROM event_feed f WHERE f.event_id = m.id AND f.account_id IN (`+seen+`)) OR m.sender_id IN (`+marks+`))
		  AND m.kind NOT IN (`+notContent+`) AND m.sender_id != '' ORDER BY m.ts DESC LIMIT ?`, append(args, scan)...)
	if err != nil {
		return nil, fmt.Errorf("conversation: %w", err)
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
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// The root is what the thread is about, however old it is.
	if h.RootID != "" && !slices.Contains(ids, h.RootID) {
		ids = append(ids, h.RootID)
	}
	var out []event.Message
	for _, id := range ids {
		m, ok, err := s.MessageByID(ctx, id)
		if err != nil {
			return nil, err
		}
		if !ok || (len(out) >= limit && m.ID != h.RootID) {
			continue
		}
		if in, err := s.covers(ctx, h, m); err != nil {
			return nil, err
		} else if in {
			out = append(out, m)
		}
	}
	slices.Reverse(out)
	return out, nil
}

// PostRoots are the conversations sessions posted in since then, as
// {chat id, root id}: the thread of each post (the post itself when it began
// one), newest first.
func (s *Store) PostRoots(ctx context.Context, since time.Time) ([][2]string, error) {
	rows, err := s.roDB.QueryContext(ctx,
		`SELECT chat_id, CASE WHEN root_id != '' THEN root_id ELSE message_id END AS root, MAX(at) AS last
		 FROM conversation_posts WHERE at >= ? GROUP BY chat_id, root ORDER BY last DESC LIMIT 500`, stamp(since))
	if err != nil {
		return nil, fmt.Errorf("post roots: %w", err)
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var r [2]string
		var last string
		if err := rows.Scan(&r[0], &r[1], &last); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// dmPostDays is how long a post in a direct chat explains what is said after.
const dmPostDays = 3

// PostUnder returns the latest post in m's conversation: the one it replies
// to, else the last in its thread, else (in a direct chat, where people just
// answer) a recent one.
func (s *Store) PostUnder(ctx context.Context, account string, m event.Message) (ConversationPost, bool, error) {
	var p ConversationPost
	if m.ReplyTo == "" && m.ThreadID == "" {
		if m.ChatType != event.ChatDM {
			return p, false, nil
		}
		posts, err := s.Posts(ctx, account, m.ChatID, m.TS.AddDate(0, 0, -dmPostDays), 1)
		if err != nil || len(posts) == 0 {
			return p, false, err
		}
		return posts[0], true, nil
	}
	err := s.roDB.QueryRowContext(ctx,
		`SELECT p.message_id, p.account, p.chat_id, p.root_id, p.target, p.session, p.title, p.about, p.at
		 FROM conversation_posts p WHERE p.account = ? AND p.chat_id = ? AND (p.message_id = ? OR (? != '' AND
		   (p.root_id = ? OR p.message_id IN (SELECT id FROM messages WHERE thread_id = ? AND thread_id != '' AND chat_id = p.chat_id))))
		 ORDER BY p.message_id = ? DESC, p.at DESC LIMIT 1`,
		account, m.ChatID, m.ReplyTo, m.ReplyTo, m.ReplyTo, m.ThreadID, m.ReplyTo).
		Scan(&p.MessageID, &p.Account, &p.ChatID, &p.RootID, &p.Target, &p.Session, &p.Title, &p.About, &p.At)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	return p, err == nil, err
}

func isOneOf(id string, bots []string) bool {
	for _, b := range bots {
		if b != "" && strings.EqualFold(id, b) {
			return true
		}
	}
	return false
}
