package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Watchers and decision models (internal/watch) are kept here with their full
// history. A subscriber owns its own: every object is keyed by the subscriber
// that wrote it, and every change and every decision leaves an audit row.
//
//	watch_objects     the current version of each watcher and model
//	watch_versions    every version ever written (PUT makes one, rollback copies an old one forward)
//	watch_audit       who changed what, when (create, update, delete, rollback, context, replay)
//	watch_outcomes    every decision: event, watcher and version, model and version, outcome, reason, cost
//	watch_cursors     the engine's position in each subscriber's feed, and readers' positions in the outcomes
//	watch_dead_letters events whose decision kept failing, until replayed
//	watch_context     the note a subscriber publishes about its current work (PUT /subscribers/me/context)
//	watch_usage       decision calls and cost per subscriber per day (budgets)
const watchSchema = `
CREATE TABLE IF NOT EXISTS watch_objects (
    subscriber TEXT NOT NULL,
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    spec       TEXT NOT NULL,
    deleted    INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    PRIMARY KEY (subscriber, kind, name)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS watch_versions (
    subscriber TEXT NOT NULL,
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    spec       TEXT NOT NULL,
    deleted    INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    created_by TEXT NOT NULL,
    note       TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (subscriber, kind, name, version)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS watch_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    at         TEXT NOT NULL,
    subscriber TEXT NOT NULL,
    actor      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    action     TEXT NOT NULL,
    version    INTEGER NOT NULL DEFAULT 0,
    detail     TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_watch_audit_sub ON watch_audit(subscriber, id);
CREATE TABLE IF NOT EXISTS watch_outcomes (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber      TEXT NOT NULL,
    source          TEXT NOT NULL,
    seq             INTEGER NOT NULL DEFAULT 0,
    event_id        TEXT NOT NULL,
    account_id      TEXT NOT NULL DEFAULT '',
    chat_id         TEXT NOT NULL DEFAULT '',
    watcher         TEXT NOT NULL DEFAULT '',
    watcher_version INTEGER NOT NULL DEFAULT 0,
    model           TEXT NOT NULL DEFAULT '',
    model_version   INTEGER NOT NULL DEFAULT 0,
    outcome         TEXT NOT NULL,
    reason          TEXT NOT NULL DEFAULT '',
    p               REAL,
    summary         TEXT NOT NULL DEFAULT '',
    lane            TEXT NOT NULL DEFAULT '',
    subagent       TEXT NOT NULL DEFAULT '',
    subagent_model TEXT NOT NULL DEFAULT '',
    view            TEXT NOT NULL DEFAULT '',
    cost_usd        REAL NOT NULL DEFAULT 0,
    latency_ms      INTEGER NOT NULL DEFAULT 0,
    feedback        TEXT NOT NULL DEFAULT '',
    at              TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_watch_outcomes_live ON watch_outcomes(subscriber, event_id) WHERE source = 'live';
CREATE INDEX IF NOT EXISTS idx_watch_outcomes_sub ON watch_outcomes(subscriber, id);
CREATE INDEX IF NOT EXISTS idx_watch_outcomes_chat ON watch_outcomes(subscriber, chat_id, at);
CREATE INDEX IF NOT EXISTS idx_watch_outcomes_at ON watch_outcomes(at);
CREATE TABLE IF NOT EXISTS watch_cursors (
    subscriber TEXT NOT NULL,
    name       TEXT NOT NULL,
    pos        INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (subscriber, name)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS watch_held (
    subscriber TEXT NOT NULL,
    event_id   TEXT NOT NULL,
    outcome    TEXT NOT NULL,
    at         TEXT NOT NULL,
    PRIMARY KEY (subscriber, event_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS watch_dead_letters (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber  TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    event_id    TEXT NOT NULL,
    account_id  TEXT NOT NULL DEFAULT '',
    chat_id     TEXT NOT NULL DEFAULT '',
    watcher     TEXT NOT NULL DEFAULT '',
    error       TEXT NOT NULL,
    attempts    INTEGER NOT NULL,
    first_at    TEXT NOT NULL,
    last_at     TEXT NOT NULL,
    replayed_at TEXT NOT NULL DEFAULT '',
    replay_outcome INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_watch_dlq_sub ON watch_dead_letters(subscriber, id);
CREATE TABLE IF NOT EXISTS watch_context (
    subscriber TEXT PRIMARY KEY,
    text       TEXT NOT NULL,
    updated_at TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS watch_usage (
    subscriber TEXT NOT NULL,
    day        TEXT NOT NULL,
    calls      INTEGER NOT NULL DEFAULT 0,
    cost_usd   REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (subscriber, day)
) WITHOUT ROWID;
`

// Kinds of watch objects.
const (
	WatchKindWatcher = "watcher"
	WatchKindModel   = "model"
)

// WatchObject is one version of a watcher or decision model.
type WatchObject struct {
	Subscriber string          `json:"subscriber"`
	Kind       string          `json:"kind"`
	Name       string          `json:"name"`
	Version    int             `json:"version"`
	Spec       json.RawMessage `json:"spec"`
	Deleted    bool            `json:"deleted,omitempty"`
	At         string          `json:"at"`
	By         string          `json:"by"`
	Note       string          `json:"note,omitempty"`
}

// ErrWatchVersion is returned when a write names a version that is not current.
var ErrWatchVersion = errors.New("watch: the object changed since that version (read it again)")

// ErrWatchNotFound is returned for an object or version that does not exist.
var ErrWatchNotFound = errors.New("watch: not found")

// PutWatchObject writes a new version of an object (or its deletion) and its
// audit row in one transaction. expect, when not negative, must be the current
// version (0: the object must not exist yet). It returns the new version.
func (s *Store) PutWatchObject(ctx context.Context, sub, kind, name string, spec []byte, deleted bool, actor, action, note string, expect int) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var cur int
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM watch_versions WHERE subscriber=? AND kind=? AND name=?`, sub, kind, name).Scan(&cur)
	if err != nil {
		return 0, err
	}
	if expect >= 0 && expect != cur {
		return 0, ErrWatchVersion
	}
	v := cur + 1
	now := time.Now().UTC().Format(time.RFC3339Nano)
	d := 0
	if deleted {
		d = 1
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO watch_versions(subscriber, kind, name, version, spec, deleted, created_at, created_by, note) VALUES (?,?,?,?,?,?,?,?,?)`,
		sub, kind, name, v, string(spec), d, now, actor, note); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO watch_objects(subscriber, kind, name, version, spec, deleted, updated_at, updated_by) VALUES (?,?,?,?,?,?,?,?)
		ON CONFLICT(subscriber, kind, name) DO UPDATE SET version=excluded.version, spec=excluded.spec, deleted=excluded.deleted, updated_at=excluded.updated_at, updated_by=excluded.updated_by`,
		sub, kind, name, v, string(spec), d, now, actor); err != nil {
		return 0, err
	}
	if err := auditTx(ctx, tx, sub, actor, kind, name, action, v, note); err != nil {
		return 0, err
	}
	return v, tx.Commit()
}

func auditTx(ctx context.Context, tx *sql.Tx, sub, actor, kind, name, action string, version int, detail string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO watch_audit(at, subscriber, actor, kind, name, action, version, detail) VALUES (?,?,?,?,?,?,?,?)`,
		time.Now().UTC().Format(time.RFC3339Nano), sub, actor, kind, name, action, version, detail)
	return err
}

// WatchAudit records an audit row outside an object write (a context note, a
// replay).
func (s *Store) WatchAudit(ctx context.Context, sub, actor, kind, name, action string, version int, detail string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := auditTx(ctx, tx, sub, actor, kind, name, action, version, detail); err != nil {
		return err
	}
	return tx.Commit()
}

// WatchObjects lists a subscriber's current objects of kind (with deleted ones
// when all), by name. An empty subscriber lists every subscriber's.
func (s *Store) WatchObjects(ctx context.Context, sub, kind string, all bool) ([]WatchObject, error) {
	// The current version's note travels with it: it says why switchboard
	// disabled a watcher.
	q := `SELECT o.subscriber, o.kind, o.name, o.version, o.spec, o.deleted, o.updated_at, o.updated_by, COALESCE(v.note, '')
		FROM watch_objects o LEFT JOIN watch_versions v
		ON v.subscriber = o.subscriber AND v.kind = o.kind AND v.name = o.name AND v.version = o.version
		WHERE o.kind = ?`
	args := []any{kind}
	if sub != "" {
		q += ` AND o.subscriber = ?`
		args = append(args, sub)
	}
	if !all {
		q += ` AND o.deleted = 0`
	}
	rows, err := s.roDB.QueryContext(ctx, q+` ORDER BY o.subscriber, o.name`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []WatchObject{}
	for rows.Next() {
		var o WatchObject
		var spec string
		var d int
		if err := rows.Scan(&o.Subscriber, &o.Kind, &o.Name, &o.Version, &spec, &d, &o.At, &o.By, &o.Note); err != nil {
			return nil, err
		}
		o.Spec, o.Deleted = json.RawMessage(spec), d != 0
		out = append(out, o)
	}
	return out, rows.Err()
}

// WatchVersions lists every version of one object, oldest first.
func (s *Store) WatchVersions(ctx context.Context, sub, kind, name string) ([]WatchObject, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT version, spec, deleted, created_at, created_by, note FROM watch_versions WHERE subscriber=? AND kind=? AND name=? ORDER BY version`, sub, kind, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []WatchObject{}
	for rows.Next() {
		o := WatchObject{Subscriber: sub, Kind: kind, Name: name}
		var spec string
		var d int
		if err := rows.Scan(&o.Version, &spec, &d, &o.At, &o.By, &o.Note); err != nil {
			return nil, err
		}
		o.Spec, o.Deleted = json.RawMessage(spec), d != 0
		out = append(out, o)
	}
	return out, rows.Err()
}

// WatchVersion returns one version of an object.
func (s *Store) WatchVersion(ctx context.Context, sub, kind, name string, version int) (WatchObject, error) {
	vs, err := s.WatchVersions(ctx, sub, kind, name)
	if err != nil {
		return WatchObject{}, err
	}
	for _, v := range vs {
		if v.Version == version {
			return v, nil
		}
	}
	return WatchObject{}, ErrWatchNotFound
}

// WatchSubscribers lists the subscribers that have at least one live watcher.
func (s *Store) WatchSubscribers(ctx context.Context) ([]string, error) {
	return s.stringColumn(ctx, `SELECT DISTINCT subscriber FROM watch_objects WHERE kind = 'watcher' AND deleted = 0 ORDER BY subscriber`)
}

// AuditRow is one watch_audit row.
type AuditRow struct {
	ID         int64  `json:"id"`
	At         string `json:"at"`
	Subscriber string `json:"subscriber"`
	Actor      string `json:"actor"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Action     string `json:"action"`
	Version    int    `json:"version,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

// WatchAuditRows lists audit rows after id (newest last), of one subscriber or all.
func (s *Store) WatchAuditRows(ctx context.Context, sub string, after int64, limit int) ([]AuditRow, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT id, at, subscriber, actor, kind, name, action, version, detail FROM watch_audit WHERE id > ?`
	args := []any{after}
	if sub != "" {
		q += ` AND subscriber = ?`
		args = append(args, sub)
	}
	rows, err := s.roDB.QueryContext(ctx, q+fmt.Sprintf(` ORDER BY id DESC LIMIT %d`, limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AuditRow{}
	for rows.Next() {
		var a AuditRow
		if err := rows.Scan(&a.ID, &a.At, &a.Subscriber, &a.Actor, &a.Kind, &a.Name, &a.Action, &a.Version, &a.Detail); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	// newest last
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, rows.Err()
}

// Outcome is one decision about one event for one subscriber.
type Outcome struct {
	ID             int64           `json:"id"`
	Subscriber     string          `json:"subscriber"`
	Source         string          `json:"source"` // live, replay (from the DLQ), decide (asked through /decide), superseded (a live decision of a placeholder whose content came later)
	Seq            int64           `json:"seq,omitempty"`
	EventID        string          `json:"event_id"`
	AccountID      string          `json:"account_id,omitempty"`
	ChatID         string          `json:"chat_id,omitempty"`
	Watcher        string          `json:"watcher,omitempty"`
	WatcherVersion int             `json:"watcher_version,omitempty"`
	Model          string          `json:"model,omitempty"`
	ModelVersion   int             `json:"model_version,omitempty"`
	Outcome        string          `json:"outcome"`
	Reason         string          `json:"reason,omitempty"`
	P              *float64        `json:"p,omitempty"`
	Summary        string          `json:"summary,omitempty"`
	Lane           string          `json:"lane,omitempty"`
	Subagent       string          `json:"subagent,omitempty"`
	SubagentModel  string          `json:"subagent_model,omitempty"`
	View           json.RawMessage `json:"event,omitempty"`
	CostUSD        float64         `json:"cost_usd,omitempty"`
	LatencyMS      int64           `json:"latency_ms,omitempty"`
	Feedback       string          `json:"feedback,omitempty"`
	At             string          `json:"at"`
}

// HoldOutcome keeps a wake back while a session holds its event's
// conversation (watch.Config.Holder). Kept once per subscriber and event.
func (s *Store) HoldOutcome(ctx context.Context, o Outcome) error {
	b, err := json.Marshal(o)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT OR IGNORE INTO watch_held(subscriber, event_id, outcome, at) VALUES (?,?,?,?)`,
		o.Subscriber, o.EventID, string(b), time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

// HeldOutcomes are the wakes kept back, oldest first (at most 500).
func (s *Store) HeldOutcomes(ctx context.Context) ([]Outcome, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT outcome FROM watch_held ORDER BY at LIMIT 500`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Outcome
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var o Outcome
		if json.Unmarshal([]byte(raw), &o) == nil {
			o.ID, o.At = 0, ""
			out = append(out, o)
		}
	}
	return out, rows.Err()
}

// DropHeldOutcome forgets a wake kept back, once recorded.
func (s *Store) DropHeldOutcome(ctx context.Context, subscriber, eventID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM watch_held WHERE subscriber = ? AND event_id = ?`, subscriber, eventID)
	return err
}

// RecordOutcome stores a decision and returns its id. A live decision for an
// event the subscriber already has one for is not stored again (inserted false).
func (s *Store) RecordOutcome(ctx context.Context, o Outcome) (id int64, inserted bool, err error) {
	if o.At == "" {
		o.At = time.Now().UTC().Format(time.RFC3339Nano)
	}
	var p any
	if o.P != nil {
		p = *o.P
	}
	view := ""
	if len(o.View) > 0 {
		view = string(o.View)
	}
	res, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO watch_outcomes(subscriber, source, seq, event_id, account_id, chat_id, watcher, watcher_version, model, model_version, outcome, reason, p, summary, lane, subagent, subagent_model, view, cost_usd, latency_ms, at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		o.Subscriber, o.Source, o.Seq, o.EventID, o.AccountID, o.ChatID, o.Watcher, o.WatcherVersion, o.Model, o.ModelVersion, o.Outcome, o.Reason, p, o.Summary, o.Lane, o.Subagent, o.SubagentModel, view, o.CostUSD, o.LatencyMS, o.At)
	if err != nil {
		return 0, false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return 0, false, nil
	}
	id, err = res.LastInsertId()
	if err == nil {
		s.notifyOutcomes()
	}
	return id, true, err
}

// OutcomeQuery filters outcome reads.
type OutcomeQuery struct {
	Subscriber  string   // "" = every subscriber (administrator)
	After       int64    // outcome id
	Outcomes    []string // wake, digest, drop ("" = all)
	Watchers    []string // only these watchers' decisions
	NotWatchers []string // not these watchers' decisions
	ChatID      string
	EventID     string
	Since       time.Time
	Limit       int
	Desc        bool
}

// Outcomes reads decisions in id order (newest first when Desc).
func (s *Store) Outcomes(ctx context.Context, q OutcomeQuery) ([]Outcome, error) {
	if q.Limit <= 0 || q.Limit > 500 {
		q.Limit = 100
	}
	sqlq := `SELECT id, subscriber, source, seq, event_id, account_id, chat_id, watcher, watcher_version, model, model_version, outcome, reason, p, summary, lane, subagent, subagent_model, view, cost_usd, latency_ms, feedback, at FROM watch_outcomes WHERE id > ?`
	args := []any{q.After}
	if q.Subscriber != "" {
		sqlq += ` AND subscriber = ?`
		args = append(args, q.Subscriber)
	}
	if len(q.Outcomes) > 0 {
		sqlq += ` AND outcome IN (` + placeholders(len(q.Outcomes)) + `)`
		for _, o := range q.Outcomes {
			args = append(args, o)
		}
	}
	if len(q.Watchers) > 0 {
		sqlq += ` AND watcher IN (` + placeholders(len(q.Watchers)) + `)`
		for _, w := range q.Watchers {
			args = append(args, w)
		}
	}
	if len(q.NotWatchers) > 0 {
		sqlq += ` AND watcher NOT IN (` + placeholders(len(q.NotWatchers)) + `)`
		for _, w := range q.NotWatchers {
			args = append(args, w)
		}
	}
	if q.ChatID != "" {
		sqlq += ` AND chat_id = ?`
		args = append(args, q.ChatID)
	}
	if q.EventID != "" {
		sqlq += ` AND event_id = ?`
		args = append(args, q.EventID)
	}
	if !q.Since.IsZero() {
		sqlq += ` AND at >= ?`
		args = append(args, q.Since.UTC().Format(time.RFC3339Nano))
	}
	order := "ASC"
	if q.Desc {
		order = "DESC"
	}
	rows, err := s.roDB.QueryContext(ctx, sqlq+fmt.Sprintf(` ORDER BY id %s LIMIT %d`, order, q.Limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Outcome{}
	for rows.Next() {
		var o Outcome
		var p sql.NullFloat64
		var view string
		if err := rows.Scan(&o.ID, &o.Subscriber, &o.Source, &o.Seq, &o.EventID, &o.AccountID, &o.ChatID, &o.Watcher, &o.WatcherVersion, &o.Model, &o.ModelVersion, &o.Outcome, &o.Reason, &p, &o.Summary, &o.Lane, &o.Subagent, &o.SubagentModel, &view, &o.CostUSD, &o.LatencyMS, &o.Feedback, &o.At); err != nil {
			return nil, err
		}
		if p.Valid {
			v := p.Float64
			o.P = &v
		}
		if view != "" {
			o.View = json.RawMessage(view)
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// HasLiveOutcome reports whether the subscriber already decided an event live.
func (s *Store) HasLiveOutcome(ctx context.Context, sub, eventID string) (bool, error) {
	var n int
	err := s.roDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM watch_outcomes WHERE subscriber=? AND event_id=? AND source='live'`, sub, eventID).Scan(&n)
	return n > 0, err
}

// OutcomeFeedback stores whether a subscriber found a decision useful. Only the
// subscriber's own outcome can be marked.
func (s *Store) OutcomeFeedback(ctx context.Context, sub string, id int64, feedback string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE watch_outcomes SET feedback=? WHERE id=? AND subscriber=?`, feedback, id, sub)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrWatchNotFound
	}
	return nil
}

// ChatRelevance counts a subscriber's decisions in a chat since a time: per
// outcome, and how many were marked useful or not.
type ChatRelevance struct {
	Wake      int `json:"wake"`
	Digest    int `json:"digest"`
	Drop      int `json:"drop"`
	Useful    int `json:"useful"`
	NotUseful int `json:"not_useful"`
}

// ChatRelevanceOf counts decisions for a chat (live ones).
func (s *Store) ChatRelevanceOf(ctx context.Context, sub, chatID string, since time.Time) (ChatRelevance, error) {
	var r ChatRelevance
	rows, err := s.roDB.QueryContext(ctx, `SELECT outcome, feedback, COUNT(*) FROM watch_outcomes WHERE subscriber=? AND chat_id=? AND at >= ? GROUP BY outcome, feedback`,
		sub, chatID, since.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return r, err
	}
	defer rows.Close()
	for rows.Next() {
		var o, f string
		var n int
		if err := rows.Scan(&o, &f, &n); err != nil {
			return r, err
		}
		switch o {
		case "wake":
			r.Wake += n
		case "digest":
			r.Digest += n
		case "drop":
			r.Drop += n
		}
		switch f {
		case "useful":
			r.Useful += n
		case "not_useful":
			r.NotUseful += n
		}
	}
	return r, rows.Err()
}

// WatchCursor returns a stored position; ok is false when never set.
func (s *Store) WatchCursor(ctx context.Context, sub, name string) (pos int64, ok bool, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT pos FROM watch_cursors WHERE subscriber=? AND name=?`, sub, name).Scan(&pos)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	return pos, err == nil, err
}

// SetWatchCursor stores a position.
func (s *Store) SetWatchCursor(ctx context.Context, sub, name string, pos int64) error {
	if !validCursorName(name) || pos < 0 || sub == "" {
		return ErrBadCursor
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO watch_cursors(subscriber, name, pos, updated_at) VALUES (?,?,?,?)
		ON CONFLICT(subscriber, name) DO UPDATE SET pos=excluded.pos, updated_at=excluded.updated_at`,
		sub, name, pos, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

// WatchCursors lists a subscriber's stored positions (every subscriber's when "").
func (s *Store) WatchCursors(ctx context.Context, sub string) (map[string]map[string]int64, error) {
	q := `SELECT subscriber, name, pos FROM watch_cursors`
	var args []any
	if sub != "" {
		q += ` WHERE subscriber = ?`
		args = append(args, sub)
	}
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var su, n string
		var p int64
		if err := rows.Scan(&su, &n, &p); err != nil {
			return nil, err
		}
		if out[su] == nil {
			out[su] = map[string]int64{}
		}
		out[su][n] = p
	}
	return out, rows.Err()
}

// OutcomesChanged returns a channel closed at the next recorded outcome.
func (s *Store) OutcomesChanged() <-chan struct{} {
	s.feedMu.Lock()
	defer s.feedMu.Unlock()
	if s.outcomeCh == nil {
		s.outcomeCh = make(chan struct{})
	}
	return s.outcomeCh
}

func (s *Store) notifyOutcomes() {
	s.feedMu.Lock()
	defer s.feedMu.Unlock()
	if s.outcomeCh != nil {
		close(s.outcomeCh)
		s.outcomeCh = nil
	}
}

// DeadLetter is an event whose decision kept failing.
type DeadLetter struct {
	ID            int64  `json:"id"`
	Subscriber    string `json:"subscriber"`
	Seq           int64  `json:"seq"`
	EventID       string `json:"event_id"`
	AccountID     string `json:"account_id,omitempty"`
	ChatID        string `json:"chat_id,omitempty"`
	Watcher       string `json:"watcher,omitempty"`
	Error         string `json:"error"`
	Attempts      int    `json:"attempts"`
	FirstAt       string `json:"first_at"`
	LastAt        string `json:"last_at"`
	ReplayedAt    string `json:"replayed_at,omitempty"`
	ReplayOutcome int64  `json:"replay_outcome,omitempty"`
}

// AddDeadLetter files an event in the dead-letter queue.
func (s *Store) AddDeadLetter(ctx context.Context, d DeadLetter) (int64, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if d.FirstAt == "" {
		d.FirstAt = now
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO watch_dead_letters(subscriber, seq, event_id, account_id, chat_id, watcher, error, attempts, first_at, last_at) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		d.Subscriber, d.Seq, d.EventID, d.AccountID, d.ChatID, d.Watcher, d.Error, d.Attempts, d.FirstAt, now)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// DeadLetters lists a subscriber's dead letters (pending only unless all).
func (s *Store) DeadLetters(ctx context.Context, sub string, all bool, limit int) ([]DeadLetter, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT id, subscriber, seq, event_id, account_id, chat_id, watcher, error, attempts, first_at, last_at, replayed_at, replay_outcome FROM watch_dead_letters WHERE 1=1`
	var args []any
	if sub != "" {
		q += ` AND subscriber = ?`
		args = append(args, sub)
	}
	if !all {
		q += ` AND replayed_at = ''`
	}
	rows, err := s.roDB.QueryContext(ctx, q+fmt.Sprintf(` ORDER BY id LIMIT %d`, limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DeadLetter{}
	for rows.Next() {
		var d DeadLetter
		if err := rows.Scan(&d.ID, &d.Subscriber, &d.Seq, &d.EventID, &d.AccountID, &d.ChatID, &d.Watcher, &d.Error, &d.Attempts, &d.FirstAt, &d.LastAt, &d.ReplayedAt, &d.ReplayOutcome); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// DeadLetterFailed records another failed replay attempt.
func (s *Store) DeadLetterFailed(ctx context.Context, id int64, errText string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watch_dead_letters SET attempts = attempts + 1, error = ?, last_at = ? WHERE id = ?`,
		errText, time.Now().UTC().Format(time.RFC3339Nano), id)
	return err
}

// DeadLetterReplayed marks a dead letter done, with the outcome its replay recorded.
func (s *Store) DeadLetterReplayed(ctx context.Context, id, outcome int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watch_dead_letters SET replayed_at = ?, replay_outcome = ? WHERE id = ?`,
		time.Now().UTC().Format(time.RFC3339Nano), outcome, id)
	return err
}

// SetWatchContext stores a subscriber's note about its current work.
func (s *Store) SetWatchContext(ctx context.Context, sub, text string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO watch_context(subscriber, text, updated_at) VALUES (?,?,?)
		ON CONFLICT(subscriber) DO UPDATE SET text=excluded.text, updated_at=excluded.updated_at`, sub, text, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

// WatchContext returns a subscriber's note ("" when none) and when it was set.
func (s *Store) WatchContext(ctx context.Context, sub string) (text, at string, err error) {
	err = s.roDB.QueryRowContext(ctx, `SELECT text, updated_at FROM watch_context WHERE subscriber=?`, sub).Scan(&text, &at)
	if err == sql.ErrNoRows {
		return "", "", nil
	}
	return text, at, err
}

// AddWatchUsage adds decision calls and cost to a subscriber's day and returns the day's totals.
func (s *Store) AddWatchUsage(ctx context.Context, sub, day string, calls int, cost float64) (int, float64, error) {
	if _, err := s.db.ExecContext(ctx, `INSERT INTO watch_usage(subscriber, day, calls, cost_usd) VALUES (?,?,?,?)
		ON CONFLICT(subscriber, day) DO UPDATE SET calls = calls + excluded.calls, cost_usd = cost_usd + excluded.cost_usd`, sub, day, calls, cost); err != nil {
		return 0, 0, err
	}
	return s.WatchUsage(ctx, sub, day)
}

// WatchUsage returns a subscriber's decision calls and cost on a day.
func (s *Store) WatchUsage(ctx context.Context, sub, day string) (int, float64, error) {
	var calls int
	var cost float64
	err := s.db.QueryRowContext(ctx, `SELECT calls, cost_usd FROM watch_usage WHERE subscriber=? AND day=?`, sub, day).Scan(&calls, &cost)
	if err == sql.ErrNoRows {
		return 0, 0, nil
	}
	return calls, cost, err
}

// RecostWatchUsageOnce counts every subscriber's calls on day at perCall
// dollars each, once per store: usage recorded before calls were counted at
// their tokens.
func (s *Store) RecostWatchUsageOnce(ctx context.Context, day string, perCall float64) error {
	const key = "watch_usage_token_cost"
	if done, err := s.GetMeta(ctx, key); err != nil || done != "" {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE watch_usage SET cost_usd = calls * ? WHERE day = ?`, perCall, day); err != nil {
		return err
	}
	return s.SetMeta(ctx, key, day)
}

// PruneOutcomes deletes decisions older than cutoff, a batch at a time (they
// share the feed's retention), and returns how many it deleted.
func (s *Store) PruneOutcomes(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		batch = 5000
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM watch_outcomes WHERE id IN (SELECT id FROM watch_outcomes WHERE at < ? ORDER BY id LIMIT ?)`,
		cutoff.UTC().Format(time.RFC3339Nano), batch)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ValidWatchName reports whether name can name a watcher or model.
func ValidWatchName(name string) bool {
	return validCursorName(name) && !strings.HasPrefix(name, ".")
}

// SenderActivity is what a scoped subscriber may learn about a sender for a
// decision: how often they wrote in chats in scope within a window, when last,
// and how often the account owner wrote in those same chats.
type SenderActivity struct {
	Messages  int    `json:"messages"`
	Chats     int    `json:"chats"`
	LastAt    string `json:"last_at,omitempty"`
	OwnerSent int    `json:"owner_sent_in_those_chats"`
}

// SenderActivityOf counts a sender's in-scope messages since a time.
func (s *Store) SenderActivityOf(ctx context.Context, platform, senderID string, scope *Scope, since time.Time) (SenderActivity, error) {
	var a SenderActivity
	if platform == "" || senderID == "" {
		return a, nil
	}
	cut := since.UTC().Format(time.RFC3339Nano)
	rows, err := s.roDB.QueryContext(ctx, `SELECT chat_id, COUNT(*), MAX(ts) FROM messages WHERE platform = ? AND sender_id = ? AND ts >= ? GROUP BY chat_id LIMIT 50`, platform, senderID, cut)
	if err != nil {
		return a, err
	}
	type chatN struct {
		chat string
		n    int
		last string
	}
	var cs []chatN
	for rows.Next() {
		var c chatN
		if err := rows.Scan(&c.chat, &c.n, &c.last); err != nil {
			rows.Close()
			return a, err
		}
		cs = append(cs, c)
	}
	rows.Close()
	for _, c := range cs {
		ok, err := s.ChatInScope(ctx, c.chat, scope)
		if err != nil {
			return a, err
		}
		if !ok {
			continue
		}
		a.Messages += c.n
		a.Chats++
		if c.last > a.LastAt {
			a.LastAt = c.last
		}
		var own int
		if err := s.roDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE chat_id = ? AND is_self = 1 AND ts >= ?`, c.chat, cut).Scan(&own); err != nil {
			return a, err
		}
		a.OwnerSent += own
	}
	return a, nil
}

// MaxOutcomeID is a subscriber's newest outcome id (0 when none).
func (s *Store) MaxOutcomeID(ctx context.Context, sub string) (int64, error) {
	var id int64
	err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM watch_outcomes WHERE subscriber = ?`, sub).Scan(&id)
	return id, err
}

// SubagentKeyRenames maps a watcher spec's earlier keys for a subagent to the
// current ones: role and role_model until Dec 2026, then briefly specialist and
// specialist_model.
var SubagentKeyRenames = map[string]string{
	"role": "subagent", "role_model": "subagent_model",
	"specialist": "subagent", "specialist_model": "subagent_model",
}

// RenameSubagentKeys returns spec with its top-level earlier subagent keys
// (SubagentKeyRenames) renamed to subagent and subagent_model, keeping the key
// order; a current key already present wins over an earlier one, and of two
// earlier keys the first in the spec wins. changed is false (and spec returned
// as is) when there was nothing to rename.
func RenameSubagentKeys(spec []byte) (out []byte, changed bool, err error) {
	dec := json.NewDecoder(strings.NewReader(string(spec)))
	dec.UseNumber()
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return spec, false, errors.New("spec: not a JSON object")
	}
	type kv struct {
		k string
		v json.RawMessage
	}
	var kvs []kv
	has := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return spec, false, err
		}
		k, _ := t.(string)
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return spec, false, err
		}
		kvs = append(kvs, kv{k, v})
		has[k] = true
	}
	var b strings.Builder
	b.WriteByte('{')
	n := 0
	for _, p := range kvs {
		k := p.k
		if to, ok := SubagentKeyRenames[k]; ok {
			changed = true
			if has[to] {
				continue
			}
			has[to] = true
			k = to
		}
		if n > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		b.Write(p.v)
		n++
	}
	b.WriteByte('}')
	if !changed {
		return spec, false, nil
	}
	return []byte(b.String()), true, nil
}

// migrateWatcherSubagent rewrites every watcher spec that still uses an
// earlier subagent key (SubagentKeyRenames) as a new version with subagent and
// subagent_model, audited as a migration; a deleted one stays deleted. Earlier
// versions in watch_versions are history and stay as they were. Runs at open;
// a no-op once done.
func (s *Store) migrateWatcherSubagent() error {
	ctx := context.Background()
	rows, err := s.db.QueryContext(ctx, `SELECT subscriber, name, spec, deleted FROM watch_objects WHERE kind=? AND (spec LIKE '%"role"%' OR spec LIKE '%"role_model"%' OR spec LIKE '%"specialist"%' OR spec LIKE '%"specialist_model"%')`, WatchKindWatcher)
	if err != nil {
		return err
	}
	type todo struct {
		sub, name string
		spec      []byte
		deleted   bool
	}
	var list []todo
	for rows.Next() {
		var t todo
		var spec string
		if err := rows.Scan(&t.sub, &t.name, &spec, &t.deleted); err != nil {
			rows.Close()
			return err
		}
		t.spec = []byte(spec)
		list = append(list, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, t := range list {
		out, changed, err := RenameSubagentKeys(t.spec)
		if err != nil || !changed {
			continue // not a spec this can read: left for the watcher's owner
		}
		if _, err := s.PutWatchObject(ctx, t.sub, WatchKindWatcher, t.name, out, t.deleted, "switchboard", "migrate", "renamed role/specialist keys to subagent/subagent_model", -1); err != nil {
			return fmt.Errorf("%s/%s: %w", t.sub, t.name, err)
		}
	}
	return nil
}
