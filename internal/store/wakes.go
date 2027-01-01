package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Wakes: work handed to an agent by other programs (docs/WAKES.md).
//
// A wake is a JSON object another program asks an agent's runtime to act on:
// a turn to run, a note to record, a message to send as the agent. Programs
// post wakes for a named target; the target's runtime reads them in order from
// a durable cursor, acts on each, and acknowledges it. Switchboard records who
// posted each one (the producer, from its credential), never trusts the body
// for that, and keeps the order: seq is the cursor, written by the single
// writer, so a reader that acknowledged seq N has seen everything below it.
//
// Wakes are not archive events. They are kept apart from event_log and the
// event feed, so the archive's readers, watchers and enrichment never see the
// work a program hands an agent, and so a wake cannot wake anyone through a
// watcher. Their cursors live in feed_cursors under the subscriber name
// "wake:<target>", which no credential can have (names have no colon).
const wakeSchema = `
CREATE TABLE IF NOT EXISTS wakes (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    target    TEXT NOT NULL,
    id        TEXT NOT NULL,
    producer  TEXT NOT NULL,
    at        TEXT NOT NULL,
    payload   TEXT NOT NULL,
    result    TEXT,
    result_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_wakes_target ON wakes(target, seq);
CREATE INDEX IF NOT EXISTS idx_wakes_target_id ON wakes(target, id);
`

// WakeKeep is how long wakes are kept after they were posted.
const WakeKeep = 30 * 24 * time.Hour

// MaxWakeLimit caps one page of wakes.
const MaxWakeLimit = 100

// wakeCursorName is the one cursor a target's runtime keeps.
const wakeCursorName = "main"

// WakeCursorSubscriber is the feed_cursors subscriber a target's cursor is
// stored under.
func WakeCursorSubscriber(target string) string { return "wake:" + target }

// Wake is one stored wake.
type Wake struct {
	Seq      int64           `json:"seq"`
	ID       string          `json:"id"`
	Target   string          `json:"target"`
	Producer string          `json:"producer"`
	At       string          `json:"at"`
	Event    json.RawMessage `json:"event"`
}

// WakePage is one read of a target's wakes. Next is what to acknowledge once
// the page is processed: the last wake's seq, or Head when there is none.
type WakePage struct {
	Wakes []Wake `json:"wakes"`
	Next  int64  `json:"next"`
	Head  int64  `json:"head"`
}

// WakeResult is what the runtime said of a wake (a send's message id, a
// refusal), as the producer reads it back.
type WakeResult struct {
	Seq      int64           `json:"seq"`
	ID       string          `json:"id"`
	Target   string          `json:"target"`
	State    string          `json:"state"` // "pending" or "done"
	Result   json.RawMessage `json:"result,omitempty"`
	ResultAt string          `json:"result_at,omitempty"`
}

var errNoWake = errors.New("no such wake")

// ErrNoWake is returned for a wake that does not exist (or is not the caller's).
var ErrNoWake = errNoWake

// WakesChanged returns a channel closed at the next wake posted. Long-polling
// runtimes wait on it instead of polling the database.
func (s *Store) WakesChanged() <-chan struct{} {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	if s.wakeCh == nil {
		s.wakeCh = make(chan struct{})
	}
	return s.wakeCh
}

func (s *Store) notifyWakes() {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	if s.wakeCh != nil {
		close(s.wakeCh)
		s.wakeCh = nil
	}
}

// AppendWake stores a wake for target, posted by producer. The same id may be
// posted again (a retry); the runtime decides what a repeat means (a turn runs
// once, a send is sent once), so every post is kept and delivered.
func (s *Store) AppendWake(ctx context.Context, target, id, producer string, event json.RawMessage, now time.Time) (int64, error) {
	if target == "" || id == "" || producer == "" {
		return 0, errors.New("wake: target, id and producer required")
	}
	var seq int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO wakes(target, id, producer, at, payload) VALUES (?,?,?,?,?) RETURNING seq`,
		target, id, producer, now.UTC().Format(time.RFC3339Nano), string(event)).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("wake: insert: %w", err)
	}
	if seq%100 == 0 {
		cutoff := now.Add(-WakeKeep).UTC().Format(time.RFC3339Nano)
		if _, err := s.db.ExecContext(ctx, `DELETE FROM wakes WHERE at < ?`, cutoff); err != nil {
			return seq, fmt.Errorf("wake: prune: %w", err)
		}
	}
	s.notifyWakes()
	return seq, nil
}

// WakeKnown says whether target was sent a wake with this id in the last WakeKeep.
func (s *Store) WakeKnown(ctx context.Context, target, id string) (bool, error) {
	var known bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM wakes WHERE target = ? AND id = ?)`, target, id).Scan(&known)
	return known, err
}

// WakeHead is the highest seq of target's wakes (0 for none).
func (s *Store) WakeHead(ctx context.Context, target string) (int64, error) {
	var head int64
	err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM wakes WHERE target = ?`, target).Scan(&head)
	return head, err
}

// Wakes returns up to limit wakes of target after seq after, oldest first.
func (s *Store) Wakes(ctx context.Context, target string, after int64, limit int) (WakePage, error) {
	if limit <= 0 || limit > MaxWakeLimit {
		limit = MaxWakeLimit
	}
	page := WakePage{Wakes: []Wake{}}
	head, err := s.WakeHead(ctx, target)
	if err != nil {
		return page, err
	}
	page.Head, page.Next = head, max(after, 0)
	rows, err := s.roDB.QueryContext(ctx,
		`SELECT seq, id, producer, at, payload FROM wakes WHERE target = ? AND seq > ? ORDER BY seq LIMIT ?`,
		target, after, limit)
	if err != nil {
		return page, fmt.Errorf("wakes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		w := Wake{Target: target}
		var payload string
		if err := rows.Scan(&w.Seq, &w.ID, &w.Producer, &w.At, &payload); err != nil {
			return page, err
		}
		w.Event = json.RawMessage(payload)
		page.Wakes = append(page.Wakes, w)
		page.Next = w.Seq
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	if len(page.Wakes) < limit && page.Next < head {
		page.Next = head
	}
	return page, nil
}

// WakeCursor is target's acknowledged position; ok is false when it was never set.
func (s *Store) WakeCursor(ctx context.Context, target string) (int64, bool, error) {
	return s.FeedCursor(ctx, WakeCursorSubscriber(target), wakeCursorName)
}

// AckWakes moves target's cursor to seq (forward only, unless replay) and
// takes the seals out of the wakes it acknowledges: a seal admits one event
// once, so a kept copy is little use, and without it a wake refused before its
// id acted cannot be posted again to act within the seal's hour. It returns
// the stored position.
func (s *Store) AckWakes(ctx context.Context, target string, seq int64, replay bool) (int64, error) {
	stored, err := s.SetFeedCursor(ctx, WakeCursorSubscriber(target), wakeCursorName, seq, replay)
	if err != nil {
		return 0, err
	}
	if err := s.scrubWakeSeals(ctx, target, stored); err != nil {
		return stored, err
	}
	return stored, nil
}

// scrubWakeSeals removes "seal" from the origin and outlet of target's wakes up
// to seq.
func (s *Store) scrubWakeSeals(ctx context.Context, target string, upto int64) error {
	rows, err := s.db.QueryContext(ctx,
		`SELECT seq, payload FROM wakes WHERE target = ? AND seq <= ? AND instr(payload, '"seal"') > 0`, target, upto)
	if err != nil {
		return fmt.Errorf("wake: seals: %w", err)
	}
	type row struct {
		seq     int64
		payload string
	}
	var todo []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.seq, &r.payload); err != nil {
			rows.Close()
			return err
		}
		todo = append(todo, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, r := range todo {
		scrubbed, changed := withoutSeals(r.payload)
		if !changed {
			continue
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE wakes SET payload = ? WHERE seq = ?`, scrubbed, r.seq); err != nil {
			return fmt.Errorf("wake: scrub %d: %w", r.seq, err)
		}
	}
	return nil
}

// withoutSeals returns payload with origin.seal and outlet.seal removed.
func withoutSeals(payload string) (string, bool) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(payload), &obj); err != nil {
		return payload, false
	}
	changed := false
	for _, key := range []string{"origin", "outlet"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var place map[string]json.RawMessage
		if err := json.Unmarshal(raw, &place); err != nil {
			continue
		}
		if _, has := place["seal"]; !has {
			continue
		}
		delete(place, "seal")
		b, err := json.Marshal(place)
		if err != nil {
			continue
		}
		obj[key] = b
		changed = true
	}
	if !changed {
		return payload, false
	}
	b, err := json.Marshal(obj)
	if err != nil {
		return payload, false
	}
	return string(b), true
}

// SetWakeResult records what the runtime made of target's wake seq. A result
// is written once; a second one for the same wake is refused.
func (s *Store) SetWakeResult(ctx context.Context, target string, seq int64, result json.RawMessage, now time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE wakes SET result = ?, result_at = ? WHERE target = ? AND seq = ? AND result IS NULL`,
		string(result), now.UTC().Format(time.RFC3339Nano), target, seq)
	if err != nil {
		return fmt.Errorf("wake: result: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var exists int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM wakes WHERE target = ? AND seq = ?`, target, seq).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return ErrNoWake
		}
		return errors.New("wake: result already recorded")
	}
	return nil
}

// WakeResultOf returns the latest wake producer posted to target under id, and
// its result when the runtime recorded one.
func (s *Store) WakeResultOf(ctx context.Context, target, id, producer string) (WakeResult, error) {
	out := WakeResult{ID: id, Target: target, State: "pending"}
	var result, resultAt sql.NullString
	q := `SELECT seq, result, result_at FROM wakes WHERE target = ? AND id = ?`
	args := []any{target, id}
	if producer != "" {
		q += ` AND producer = ?`
		args = append(args, producer)
	}
	err := s.roDB.QueryRowContext(ctx, q+` ORDER BY seq DESC LIMIT 1`, args...).Scan(&out.Seq, &result, &resultAt)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrNoWake
	}
	if err != nil {
		return out, err
	}
	if result.Valid {
		out.State, out.Result, out.ResultAt = "done", json.RawMessage(result.String), resultAt.String
	}
	return out, nil
}

// WakeStatus is one target's position: how many wakes wait and since when.
type WakeStatus struct {
	Target        string `json:"target"`
	Head          int64  `json:"head"`
	Cursor        int64  `json:"cursor"`
	Acked         bool   `json:"acked"`
	Waiting       int64  `json:"waiting"`
	BehindSeconds int64  `json:"behind_seconds"`
	UpdatedAt     string `json:"updated_at,omitempty"`
}

// WakeStatuses lists every target's position.
func (s *Store) WakeStatuses(ctx context.Context) ([]WakeStatus, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT target, MAX(seq) FROM wakes GROUP BY target ORDER BY target`)
	if err != nil {
		return nil, err
	}
	out := []WakeStatus{}
	for rows.Next() {
		var st WakeStatus
		if err := rows.Scan(&st.Target, &st.Head); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, st)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	for i := range out {
		st := &out[i]
		var updated sql.NullString
		err := s.roDB.QueryRowContext(ctx, `SELECT seq, updated_at FROM feed_cursors WHERE subscriber = ? AND name = ?`,
			WakeCursorSubscriber(st.Target), wakeCursorName).Scan(&st.Cursor, &updated)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		st.Acked, st.UpdatedAt = err == nil, updated.String
		var at sql.NullString
		if err := s.roDB.QueryRowContext(ctx, `SELECT COUNT(*), MIN(at) FROM wakes WHERE target = ? AND seq > ?`,
			st.Target, st.Cursor).Scan(&st.Waiting, &at); err != nil {
			return nil, err
		}
		if t, perr := time.Parse(time.RFC3339Nano, at.String); at.Valid && perr == nil {
			st.BehindSeconds = max(int64(now.Sub(t).Seconds()), 0)
		}
	}
	return out, nil
}
