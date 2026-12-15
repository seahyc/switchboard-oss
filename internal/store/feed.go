package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// The event feed is the durable, replayable order of what the daemon ingested.
// Each row is one sighting: an event seen through one account. The account that
// first ingested an event writes its "first" row; when another connected account
// sees the same event (an email delivered to two mailboxes, a group two accounts
// are in) it writes a further row, so the second account's subscribers receive
// the event too, while the archive keeps one copy.
//
// seq is the cursor. Rows are written by the single writer connection inside
// the ingesting transaction, so seq order is commit order and a reader that has
// seen seq N has seen every row below it: a subscriber that stores the last seq
// it processed and asks for what is after it misses nothing and, after a crash
// before it stored the seq, sees some rows again (at least once; the event id is
// the idempotency key, except that an empty placeholder whose content arrives
// later is put on the feed again under the same id: see requeueFirst).
//
// chat_accounts records which accounts have seen each chat, so a scoped
// subscriber's chat list and reads are limited to chats its accounts are in.
const feedSchema = `
CREATE TABLE IF NOT EXISTS event_feed (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id   TEXT NOT NULL,
    platform   TEXT NOT NULL,
    account_id TEXT NOT NULL,
    chat_id    TEXT NOT NULL,
    first      INTEGER NOT NULL,
    at         TEXT NOT NULL,
    UNIQUE(event_id, account_id)
);
CREATE INDEX IF NOT EXISTS idx_event_feed_chat ON event_feed(chat_id, first);
CREATE INDEX IF NOT EXISTS idx_event_feed_account ON event_feed(account_id, seq);
CREATE INDEX IF NOT EXISTS idx_event_feed_at ON event_feed(at);
CREATE TABLE IF NOT EXISTS chat_accounts (
    chat_id    TEXT NOT NULL,
    account_id TEXT NOT NULL,
    PRIMARY KEY (chat_id, account_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_chat_accounts_account ON chat_accounts(account_id, chat_id);
CREATE TABLE IF NOT EXISTS feed_cursors (
    subscriber TEXT NOT NULL,
    name       TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (subscriber, name)
) WITHOUT ROWID;
`

// MaxFeedLimit caps one feed page.
const MaxFeedLimit = 500

// FeedEntry is one sighting in the feed. Event is the canonical message without
// its raw payload. For a sighting through a second account (First false) the
// event's account_id, platform and chat_id are those of that account, so a
// subscriber sees the event as its own account saw it and nothing of the
// account that ingested it first.
type FeedEntry struct {
	Seq       int64         `json:"seq"`
	ID        string        `json:"id"`
	AccountID string        `json:"account_id"`
	ChatID    string        `json:"chat_id"`
	First     bool          `json:"first"`
	Event     event.Message `json:"event"`
}

// FeedPage is one read of the feed. Next is the cursor to ask from next time:
// the last entry's seq, or Head when the page is not full (everything up to Head
// that the scope admits has been returned, so the reader can skip past rows its
// scope hides).
type FeedPage struct {
	Entries []FeedEntry `json:"entries"`
	Next    int64       `json:"next"`
	Head    int64       `json:"head"`
	// Gap is set when the position asked from is older than the oldest row kept
	// (retention pruned what was between): the page starts at the oldest kept row.
	Gap bool `json:"gap,omitempty"`
	// Oldest is the oldest seq still kept, reported with Gap.
	Oldest int64 `json:"oldest,omitempty"`
}

// FeedOpts narrows a feed read beyond the scope.
type FeedOpts struct {
	// Partition and Partitions split the feed between workers: a row belongs to
	// partition k of n when a stable hash of its chat id mod n is k, so one chat
	// always goes to the same worker and keeps its order. Partitions 0 or 1: all.
	Partition, Partitions int
	// KeepRaw keeps each event's raw platform payload (the watch engine reduces
	// it to the fields rules use; it never leaves the daemon).
	KeepRaw bool
}

// ChatPartition is the partition (0..n-1) a chat belongs to among n: FNV-1a of
// the chat id. Stable across restarts and versions; the API documents it.
func ChatPartition(chatID string, n int) int {
	if n <= 1 {
		return 0
	}
	h := uint32(2166136261)
	for i := 0; i < len(chatID); i++ {
		h ^= uint32(chatID[i])
		h *= 16777619
	}
	return int(h % uint32(n))
}

// recordSighting writes a feed row (and the chat's account) for event id seen
// through m's account and chat. It is a no-op when that account already has a
// row for the event. It returns whether a row was written.
func recordSighting(ctx context.Context, tx *sql.Tx, id string, m event.Message, first bool) (bool, error) {
	f := 0
	if first {
		f = 1
	}
	res, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO event_feed(event_id, platform, account_id, chat_id, first, at) VALUES (?,?,?,?,?,?)`,
		id, m.Platform, m.AccountID, m.ChatID, f, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return false, fmt.Errorf("feed: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO chat_accounts(chat_id, account_id) VALUES (?,?)`, m.ChatID, m.AccountID); err != nil {
		return false, fmt.Errorf("feed: chat account: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// requeueFirst moves an event's first row to the end of the feed: an upgraded
// placeholder is new content under an old id, and readers past its old seq must
// see it.
func requeueFirst(ctx context.Context, tx *sql.Tx, m event.Message) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM event_feed WHERE event_id=? AND account_id=?`, m.ID, m.AccountID); err != nil {
		return fmt.Errorf("feed: requeue: %w", err)
	}
	// The watchers decided the empty placeholder; the event is decided once per
	// subscriber, so its live outcome would keep the real content from ever being
	// decided. Keep the old outcome for the record under another source and let
	// the requeued sighting be decided afresh.
	if _, err := tx.ExecContext(ctx, `UPDATE watch_outcomes SET source='superseded' WHERE event_id=? AND source='live'`, m.ID); err != nil {
		return fmt.Errorf("feed: requeue: supersede outcomes: %w", err)
	}
	_, err := recordSighting(ctx, tx, m.ID, m, true)
	return err
}

// FeedChanged returns a channel closed at the next feed write. Long-polling
// readers wait on it instead of polling the database.
func (s *Store) FeedChanged() <-chan struct{} {
	s.feedMu.Lock()
	defer s.feedMu.Unlock()
	if s.feedCh == nil {
		s.feedCh = make(chan struct{})
	}
	return s.feedCh
}

func (s *Store) notifyFeed() {
	s.feedMu.Lock()
	defer s.feedMu.Unlock()
	if s.feedCh != nil {
		close(s.feedCh)
		s.feedCh = nil
	}
}

// Feed returns up to limit sightings after seq after, oldest first, that scope
// admits (nil: all).
func (s *Store) Feed(ctx context.Context, after int64, limit int, scope *Scope) (FeedPage, error) {
	return s.FeedWith(ctx, after, limit, scope, FeedOpts{})
}

// FeedWith is Feed with a partition filter. A partitioned read scans on past
// rows of other partitions; Next is then the last row scanned, so a reader that
// acknowledges it never sees those rows (they are another worker's).
func (s *Store) FeedWith(ctx context.Context, after int64, limit int, scope *Scope, o FeedOpts) (FeedPage, error) {
	if limit <= 0 || limit > MaxFeedLimit {
		limit = 100
	}
	if o.Partitions > 1 && (o.Partition < 0 || o.Partition >= o.Partitions) {
		return FeedPage{}, fmt.Errorf("feed: partition %d of %d", o.Partition, o.Partitions)
	}
	// One read transaction: the head and the rows come from the same snapshot.
	tx, err := s.roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return FeedPage{}, err
	}
	defer tx.Rollback()
	page := FeedPage{Entries: []FeedEntry{}}
	var oldest int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0), COALESCE(MIN(seq), 0) FROM event_feed`).Scan(&page.Head, &oldest); err != nil {
		return FeedPage{}, fmt.Errorf("feed head: %w", err)
	}
	if after < 0 {
		after = 0
	}
	page.Next = after
	if after >= page.Head {
		return page, nil
	}
	// Retention pruned rows the reader never saw: start at the oldest kept and say so.
	// seq starts at 1, so after 0 with oldest 1 is no gap.
	if oldest > after+1 {
		var pruned int64
		_ = tx.QueryRowContext(ctx, `SELECT CAST(value AS INTEGER) FROM meta WHERE key = ?`, feedPrunedKey).Scan(&pruned)
		if pruned > after {
			page.Gap, page.Oldest = true, oldest
		}
	}
	scan := limit
	if o.Partitions > 1 {
		scan = MaxFeedLimit
	}
	q := `SELECT f.seq, f.event_id, f.platform, f.account_id, f.chat_id, f.first, e.body, e.body_z
	      FROM event_feed f JOIN event_log e ON e.id = f.event_id
	      WHERE f.seq > ? AND f.seq <= ?`
	var scopeArgs []any
	if scope != nil {
		cond, condArgs := scope.eventSQL("f.platform", "f.account_id", "f.chat_id", "f.event_id")
		q += " AND " + cond
		scopeArgs = condArgs
	}
	q += fmt.Sprintf(" ORDER BY f.seq LIMIT %d", scan)
	from, scanned, full := after, after, false
	for !full {
		args := append([]any{from, page.Head}, scopeArgs...)
		n, last, err := s.feedBatch(ctx, tx, q, args, &page, limit, o)
		if err != nil {
			return FeedPage{}, err
		}
		if last > scanned {
			scanned = last
		}
		full = len(page.Entries) == limit
		if n < scan || o.Partitions <= 1 {
			break
		}
		from = last
	}
	switch {
	case full:
		page.Next = page.Entries[len(page.Entries)-1].Seq
	default:
		page.Next = page.Head
	}
	return page, nil
}

// feedBatch reads one batch of rows into page (up to limit entries in all) and
// returns how many rows it scanned and the last seq scanned.
func (s *Store) feedBatch(ctx context.Context, tx *sql.Tx, q string, args []any, page *FeedPage, limit int, o FeedOpts) (int, int64, error) {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, 0, fmt.Errorf("feed: %w", err)
	}
	defer rows.Close()
	n := 0
	var last int64
	for rows.Next() {
		var (
			e        FeedEntry
			platform string
			first    int
			body     string
			bodyZ    []byte
		)
		if err := rows.Scan(&e.Seq, &e.ID, &platform, &e.AccountID, &e.ChatID, &first, &body, &bodyZ); err != nil {
			return 0, 0, err
		}
		n++
		last = e.Seq
		if o.Partitions > 1 && ChatPartition(e.ChatID, o.Partitions) != o.Partition {
			continue
		}
		raw, err := logBody(body, bodyZ)
		if err != nil {
			return 0, 0, fmt.Errorf("feed: event %s: %w", e.ID, err)
		}
		if err := json.Unmarshal(raw, &e.Event); err != nil {
			return 0, 0, fmt.Errorf("feed: event %s: %w", e.ID, err)
		}
		if !o.KeepRaw {
			e.Event.Raw = nil
		}
		e.First = first != 0
		if !e.First {
			e.Event.Platform, e.Event.AccountID, e.Event.ChatID = platform, e.AccountID, e.ChatID
		}
		page.Entries = append(page.Entries, e)
		if len(page.Entries) == limit {
			break
		}
	}
	return n, last, rows.Err()
}

// FeedSeqAt is the position to read from to get the rows written at or after t:
// the seq just before the first such row, or the head when there is none.
//
// `at` is RFC3339Nano text, whose fraction is trimmed, so text order is not time
// order within a second ("…:05.5Z" sorts before "…:05Z"). Whole seconds compare
// right as their prefix ("…:05" sorts before every time in that second and
// after every time in the one before), so rows from the next second on are found
// by text, and rows of t's own second are read and compared as times.
func (s *Store) FeedSeqAt(ctx context.Context, t time.Time) (int64, error) {
	t = t.UTC()
	second := t.Truncate(time.Second)
	const prefix = "2006-01-02T15:04:05"
	var seq sql.NullInt64
	err := s.roDB.QueryRowContext(ctx, `SELECT MIN(seq) FROM event_feed WHERE at >= ?`,
		second.Add(time.Second).Format(prefix)).Scan(&seq)
	if err != nil {
		return 0, err
	}
	rows, err := s.roDB.QueryContext(ctx, `SELECT seq, at FROM event_feed WHERE at >= ? AND at < ?`,
		second.Format(prefix), second.Add(time.Second).Format(prefix))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var n int64
		var at string
		if err := rows.Scan(&n, &at); err != nil {
			return 0, err
		}
		when, err := time.Parse(time.RFC3339Nano, at)
		if err == nil && !when.Before(t) && (!seq.Valid || n < seq.Int64) {
			seq = sql.NullInt64{Int64: n, Valid: true}
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if !seq.Valid {
		return s.FeedHead(ctx)
	}
	return seq.Int64 - 1, nil
}

// FeedRetention is how long feed rows are kept. The events themselves (the
// archive) are kept for good; only the order of sightings is pruned.
const FeedRetention = 400 * 24 * time.Hour

const feedPrunedKey = "feed_pruned_through_seq"

// PruneFeed deletes feed rows written before cutoff, at most batch at a time,
// and returns how many it deleted. The newest row is never deleted, so the head
// (and with it every stored cursor's meaning) survives. It records the highest
// pruned seq, so a reader from before it learns of the gap.
func (s *Store) PruneFeed(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		batch = 5000
	}
	var maxSeq sql.NullInt64
	if err := s.db.QueryRowContext(ctx,
		`SELECT MAX(seq) FROM (SELECT seq FROM event_feed WHERE at < ? AND seq < (SELECT MAX(seq) FROM event_feed) ORDER BY seq LIMIT ?)`,
		cutoff.UTC().Format(time.RFC3339Nano), batch).Scan(&maxSeq); err != nil {
		return 0, fmt.Errorf("feed prune: %w", err)
	}
	if !maxSeq.Valid {
		return 0, nil
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM event_feed WHERE seq <= ? AND at < ?`, maxSeq.Int64, cutoff.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("feed prune: %w", err)
	}
	n, _ := res.RowsAffected()
	if n > 0 && maxSeq.Int64 > s.metaInt(ctx, feedPrunedKey) {
		if err := s.SetMeta(ctx, feedPrunedKey, fmt.Sprint(maxSeq.Int64)); err != nil {
			return n, err
		}
	}
	return n, nil
}

// ErrBadCursor is returned for a cursor name or position that cannot be stored.
var ErrBadCursor = errors.New("feed cursor: name must be 1-64 letters, digits, '.', '_' or '-', and seq not negative")

func validCursorName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// SetFeedCursor stores a subscriber's named cursor and returns the seq stored.
// It only moves forward: an acknowledgement older than the stored cursor (a
// late, retried request landing after a newer one) is ignored, so the cursor
// is monotonic and nothing already acknowledged is delivered again. Moving
// back is explicit: with replay the cursor is set to seq whatever it was.
// Delivery stays at least once: an acknowledgement is still the subscriber's
// "processed up to here", and nothing ever moves the cursor past it.
func (s *Store) SetFeedCursor(ctx context.Context, subscriber, name string, seq int64, replay bool) (int64, error) {
	if !validCursorName(name) || seq < 0 || subscriber == "" {
		return 0, ErrBadCursor
	}
	var stored int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO feed_cursors(subscriber, name, seq, updated_at) VALUES (?,?,?,?)
		 ON CONFLICT(subscriber, name) DO UPDATE SET seq=excluded.seq, updated_at=excluded.updated_at
		 WHERE excluded.seq >= feed_cursors.seq OR ?
		 RETURNING seq`,
		subscriber, name, seq, time.Now().UTC().Format(time.RFC3339Nano), replay).Scan(&stored)
	if err == sql.ErrNoRows {
		// The upsert's WHERE kept the row as it was: read what is stored.
		err = s.db.QueryRowContext(ctx, `SELECT seq FROM feed_cursors WHERE subscriber=? AND name=?`, subscriber, name).Scan(&stored)
	}
	return stored, err
}

// FeedCursor returns a subscriber's named cursor; ok is false when it was never set.
func (s *Store) FeedCursor(ctx context.Context, subscriber, name string) (seq int64, ok bool, err error) {
	if !validCursorName(name) {
		return 0, false, ErrBadCursor
	}
	err = s.roDB.QueryRowContext(ctx, `SELECT seq FROM feed_cursors WHERE subscriber=? AND name=?`, subscriber, name).Scan(&seq)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	return seq, err == nil, err
}

// FeedCursorInfo is one stored cursor and how far it is behind the head.
type FeedCursorInfo struct {
	Subscriber string `json:"subscriber"`
	Name       string `json:"name"`
	Seq        int64  `json:"seq"`
	Lag        int64  `json:"lag"`
	UpdatedAt  string `json:"updated_at"`
	// BehindSeconds is how long ago the oldest feed row the cursor has not
	// reached was written: 0 when caught up. A reader that stopped shows here
	// before its row count grows.
	BehindSeconds int64 `json:"behind_seconds"`
	// OldestUnreadAt is when that row was written ("" when caught up).
	OldestUnreadAt string `json:"oldest_unread_at,omitempty"`
}

// DeleteFeedCursor retires a reader's cursor (one that nothing reads any
// more, so it no longer counts as lagging). It reports whether one existed. A
// reader that comes back starts again at the feed head, as a new cursor does.
func (s *Store) DeleteFeedCursor(ctx context.Context, subscriber, name string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM feed_cursors WHERE subscriber = ? AND name = ?`, subscriber, name)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// FeedCursors lists stored cursors (of one subscriber, or all when empty) with
// their lag behind the feed head.
func (s *Store) FeedCursors(ctx context.Context, subscriber string) ([]FeedCursorInfo, error) {
	var head int64
	if err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed`).Scan(&head); err != nil {
		return nil, err
	}
	// A wake target's cursor (wakes.go) counts wakes, not feed rows: not listed here.
	q := `SELECT subscriber, name, seq, updated_at FROM feed_cursors WHERE subscriber NOT LIKE 'wake:%'`
	var args []any
	if subscriber != "" {
		q += ` AND subscriber = ?`
		args = append(args, subscriber)
	}
	rows, err := s.roDB.QueryContext(ctx, q+` ORDER BY subscriber, name`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []FeedCursorInfo{}
	for rows.Next() {
		var c FeedCursorInfo
		if err := rows.Scan(&c.Subscriber, &c.Name, &c.Seq, &c.UpdatedAt); err != nil {
			return nil, err
		}
		c.Lag = max(head-c.Seq, 0)
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	now := time.Now().UTC()
	for i := range out {
		if out[i].Lag == 0 {
			continue
		}
		var at string
		err := s.roDB.QueryRowContext(ctx, `SELECT at FROM event_feed WHERE seq > ? ORDER BY seq LIMIT 1`, out[i].Seq).Scan(&at)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[i].OldestUnreadAt = at
		if t, perr := time.Parse(time.RFC3339Nano, at); perr == nil {
			out[i].BehindSeconds = max(int64(now.Sub(t).Seconds()), 0)
		}
	}
	return out, nil
}

// Sighting is one account an event was seen through, and the chat it was in there.
type Sighting struct {
	Platform  string `json:"platform"`
	AccountID string `json:"account_id"`
	ChatID    string `json:"chat_id"`
}

// Sightings returns, for each event id, the accounts it was seen through
// besides its own (event_feed rows that are not the first). Events ingested
// before the feed existed have none.
func (s *Store) Sightings(ctx context.Context, ids []string) (map[string][]Sighting, error) {
	out := map[string][]Sighting{}
	for start := 0; start < len(ids); start += 400 {
		batch := ids[start:min(start+400, len(ids))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		rows, err := s.roDB.QueryContext(ctx,
			`SELECT event_id, platform, account_id, chat_id FROM event_feed WHERE first = 0 AND event_id IN (`+placeholders(len(batch))+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			var sg Sighting
			if err := rows.Scan(&id, &sg.Platform, &sg.AccountID, &sg.ChatID); err != nil {
				rows.Close()
				return nil, err
			}
			out[id] = append(out[id], sg)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// SightedInChat returns the ids of events another account first ingested that
// were seen in chatID through a further account (an email that reached a second
// mailbox, filed there under that mailbox's thread).
func (s *Store) SightedInChat(ctx context.Context, chatID string) ([]string, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT event_id FROM event_feed WHERE chat_id = ? AND first = 0`, chatID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ScopeMessages keeps the messages scope admits: those seen through an account
// in scope, in a chat in scope. A message seen in scope only through a further
// account is shown as that account saw it (its account, platform and chat).
// Order is kept.
func (s *Store) ScopeMessages(ctx context.Context, msgs []event.Message, scope *Scope) ([]event.Message, error) {
	if scope == nil {
		return msgs, nil
	}
	scope = s.BindScope(ctx, scope)
	var others []string
	for _, m := range msgs {
		if !scope.AllowsEvent(m.ID, m.Platform, m.ChatID, m.AccountID) {
			others = append(others, m.ID)
		}
	}
	var seen map[string][]Sighting
	if len(others) > 0 {
		var err error
		if seen, err = s.Sightings(ctx, others); err != nil {
			return nil, err
		}
	}
	out := make([]event.Message, 0, len(msgs))
	for _, m := range msgs {
		if scope.AllowsEvent(m.ID, m.Platform, m.ChatID, m.AccountID) {
			out = append(out, m)
			continue
		}
		for _, sg := range seen[m.ID] {
			if scope.AllowsEvent(m.ID, sg.Platform, sg.ChatID, sg.AccountID) {
				m.Platform, m.AccountID, m.ChatID = sg.Platform, sg.AccountID, sg.ChatID
				out = append(out, m)
				break
			}
		}
	}
	return out, nil
}

// ChatInScope reports whether an account in scope has seen chatID and the
// chat passes the scope's chat filters.
func (s *Store) ChatInScope(ctx context.Context, chatID string, scope *Scope) (bool, error) {
	if scope == nil {
		return true, nil
	}
	scope = s.BindScope(ctx, scope)
	rows, err := s.roDB.QueryContext(ctx, `SELECT account_id FROM chat_accounts WHERE chat_id = ?`, chatID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	platform, _, _ := strings.Cut(chatID, ":")
	for rows.Next() {
		var acc string
		if err := rows.Scan(&acc); err != nil {
			return false, err
		}
		if scope.Allows(platform, chatID, acc) {
			return true, nil
		}
	}
	return false, rows.Err()
}

// ReadScoped reads a chat for a scoped subscriber: the chat's messages the scope
// admits, plus events filed in another account's chat that were seen in this
// chat through an account in scope, ordered and limited like ReadWindow.
func (s *Store) ReadScoped(ctx context.Context, chatID string, o ReadOpts, scope *Scope) ([]event.Message, error) {
	ok, err := s.ChatInScope(ctx, chatID, scope)
	if err != nil || !ok {
		return []event.Message{}, err
	}
	msgs, err := s.ReadWindow(ctx, chatID, o)
	if err != nil {
		return nil, err
	}
	ids, err := s.SightedInChat(ctx, chatID)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		m, ok, err := s.MessageByID(ctx, id)
		if err != nil {
			return nil, err
		}
		if !ok || (!o.Since.IsZero() && m.TS.Before(o.Since)) || (!o.Before.IsZero() && !m.TS.Before(o.Before)) {
			continue
		}
		m.Raw = nil
		msgs = append(msgs, m)
	}
	if len(ids) > 0 {
		sort.SliceStable(msgs, func(i, j int) bool {
			if o.Desc {
				return msgs[i].TS.After(msgs[j].TS)
			}
			return msgs[i].TS.Before(msgs[j].TS)
		})
		if o.Limit > 0 && len(msgs) > o.Limit {
			msgs = msgs[:o.Limit]
		}
	}
	return s.ScopeMessages(ctx, msgs, scope)
}

// ListChatsScoped is ListChats limited to chats an account in scope has seen.
func (s *Store) ListChatsScoped(ctx context.Context, platform string, since time.Time, limit int, scope *Scope) ([]ChatSummary, error) {
	return s.listChats(ctx, platform, since, limit, scope)
}

// AccountSummary is one account the archive has events from.
type AccountSummary struct {
	AccountID string `json:"account_id"`
	Platform  string `json:"platform"`
	Chats     int    `json:"chats"`
}

// Accounts lists the accounts that have seen at least one chat, limited to scope.
func (s *Store) Accounts(ctx context.Context, scope *Scope) ([]AccountSummary, error) {
	q := `SELECT account_id, COUNT(*) FROM chat_accounts`
	var args []any
	if scope != nil {
		cond, a := scope.accountSQL("account_id")
		q += " WHERE " + cond
		args = a
	}
	rows, err := s.roDB.QueryContext(ctx, q+` GROUP BY account_id ORDER BY account_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AccountSummary{}
	for rows.Next() {
		var a AccountSummary
		if err := rows.Scan(&a.AccountID, &a.Chats); err != nil {
			return nil, err
		}
		a.Platform, _, _ = strings.Cut(a.AccountID, ":")
		out = append(out, a)
	}
	return out, rows.Err()
}

const chatAccountsBackfillKey = "chat_accounts_backfill_rowid"

// BackfillChatAccounts fills chat_accounts from messages stored before it
// existed, one batch of message rows per call, in short write transactions. It
// returns done once every row has been visited. Progress is kept in meta, so it
// resumes after a restart.
func (s *Store) BackfillChatAccounts(ctx context.Context, batch int) (done bool, err error) {
	if batch <= 0 {
		batch = 20000
	}
	var maxRow int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rowid), 0) FROM messages`).Scan(&maxRow); err != nil {
		return false, err
	}
	from := s.metaInt(ctx, chatAccountsBackfillKey)
	if from >= maxRow {
		return true, nil
	}
	to := min(from+int64(batch), maxRow)
	if _, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO chat_accounts(chat_id, account_id)
		 SELECT DISTINCT chat_id, account_id FROM messages WHERE rowid > ? AND rowid <= ?`, from, to); err != nil {
		return false, fmt.Errorf("chat accounts backfill: %w", err)
	}
	if err := s.SetMeta(ctx, chatAccountsBackfillKey, fmt.Sprint(to)); err != nil {
		return false, err
	}
	return to >= maxRow, nil
}

// FeedHead is the newest seq in the feed (0 when empty).
func (s *Store) FeedHead(ctx context.Context) (int64, error) {
	var head int64
	err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM event_feed`).Scan(&head)
	return head, err
}

// AccountsNewest is when the newest sighting through any of accounts was
// recorded, and which account it was. Zero when none.
func (s *Store) AccountsNewest(ctx context.Context, accounts []string) (newest time.Time, account string, err error) {
	for _, a := range accounts {
		var at string
		err := s.roDB.QueryRowContext(ctx, `SELECT at FROM event_feed WHERE account_id = ? ORDER BY seq DESC LIMIT 1`, a).Scan(&at)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return time.Time{}, "", err
		}
		if t, perr := time.Parse(time.RFC3339Nano, at); perr == nil && t.After(newest) {
			newest, account = t.UTC(), a
		}
	}
	return newest, account, nil
}

// FeedRow returns the feed entry at seq with its raw payload (false when
// retention or a requeue removed it).
func (s *Store) FeedRow(ctx context.Context, seq int64) (FeedEntry, bool, error) {
	tx, err := s.roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return FeedEntry{}, false, err
	}
	defer tx.Rollback()
	var page FeedPage
	q := `SELECT f.seq, f.event_id, f.platform, f.account_id, f.chat_id, f.first, e.body, e.body_z
	      FROM event_feed f JOIN event_log e ON e.id = f.event_id WHERE f.seq = ?`
	if _, _, err := s.feedBatch(ctx, tx, q, []any{seq}, &page, 1, FeedOpts{KeepRaw: true}); err != nil {
		return FeedEntry{}, false, err
	}
	if len(page.Entries) == 0 {
		return FeedEntry{}, false, nil
	}
	return page.Entries[0], true, nil
}

// BindScope returns scope bound to the chat index: Allows then knows which
// chats are direct messages (ExcludeDMAccounts). A chat the index lacks, or
// whose type is empty, counts as a DM. Known types are cached.
func (s *Store) BindScope(ctx context.Context, scope *Scope) *Scope {
	if scope == nil {
		return scope
	}
	if len(scope.Reopen) > 0 {
		scope = scope.BindClasses(func(id string) string { return s.EventClass(ctx, id) })
	}
	if len(scope.ExcludeDMAccounts) == 0 {
		return scope
	}
	return scope.Bind(func(chatID string) bool {
		// Only a known type other than a DM lets the chat through: an empty
		// or missing type counts as a DM (fail closed). Known types are cached.
		if v, ok := s.chatTypes.Load(chatID); ok {
			return v.(string) == event.ChatDM || v.(string) == ""
		}
		var t string
		if err := s.roDB.QueryRowContext(ctx, `SELECT chat_type FROM chats WHERE chat_id = ?`, chatID).Scan(&t); err != nil {
			return true
		}
		if t != "" {
			s.chatTypes.Store(chatID, t)
		}
		return t == event.ChatDM || t == ""
	})
}
