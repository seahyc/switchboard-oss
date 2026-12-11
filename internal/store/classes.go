package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// DataClass is one kind of the owner's data (where he is, his calendar, his
// travel, his money, his mail, his direct messages) and who besides the owner
// may read it. Classes are tried in the order the file lists them and the
// first whose Platforms include the event's and whose Match (a jq expression
// over the watcher view, internal/watch) is true is the event's class, so a
// class that must stay the owner's (money, say: no audiences) goes before one
// that is shared (travel). An event no class takes has none.
//
// A class only re-opens: a sighting the owner-only marking hides is shown to a
// credential carrying one of the class's Audiences when the sighting's account
// matches Accounts (or, for a direct message, DMAccounts), each written
// exactly as in owner_only.accounts or owner_only.dm_accounts. The
// credential's own scope still bounds what it reads. Which classes exist and
// who reads them is the deployment's to configure; Switchboard knows none.
type DataClass struct {
	Name       string   `json:"name"`
	Platforms  []string `json:"platforms"`
	Match      string   `json:"match"`
	Accounts   []string `json:"accounts,omitempty"`
	DMAccounts []string `json:"dm_accounts,omitempty"`
	Audiences  []string `json:"audiences"`
}

// Reopen is a class a credential's audiences may read, and the owner-only
// sightings it re-opens.
type Reopen struct {
	Class      string
	Accounts   []string
	DMAccounts []string
}

func (o OwnerOnly) validateClasses() error {
	seen := map[string]bool{}
	for i, c := range o.Classes {
		if !validAudience(c.Name) || seen[c.Name] {
			return fmt.Errorf("owner_only: classes[%d]: name %q: unique, 1-64 letters, digits, '.', '_' or '-'", i, c.Name)
		}
		seen[c.Name] = true
		if len(c.Platforms) == 0 {
			return fmt.Errorf("owner_only: class %q: platforms is required (it bounds what is classified)", c.Name)
		}
		if c.Match == "" {
			return fmt.Errorf("owner_only: class %q: match is required (\"true\" for every event of its platforms)", c.Name)
		}
		for _, a := range c.Audiences {
			if !validAudience(a) {
				return fmt.Errorf("owner_only: class %q: audience %q: 1-64 letters, digits, '.', '_' or '-'", c.Name, a)
			}
		}
		if len(c.Audiences) > 0 && len(c.Accounts) == 0 && len(c.DMAccounts) == 0 {
			return fmt.Errorf("owner_only: class %q has audiences but re-opens no accounts", c.Name)
		}
		for _, a := range c.Accounts {
			if !inList(o.Accounts, a) {
				return fmt.Errorf("owner_only: class %q: %q is not one of owner_only.accounts", c.Name, a)
			}
		}
		for _, a := range c.DMAccounts {
			if !inList(o.DMAccounts, a) {
				return fmt.Errorf("owner_only: class %q: %q is not one of owner_only.dm_accounts", c.Name, a)
			}
		}
	}
	return nil
}

// knownAudience reports whether an audience is defined: an account grant or
// named by a class.
func (o OwnerOnly) knownAudience(a string) bool {
	if _, ok := o.Audiences[a]; ok {
		return true
	}
	for _, c := range o.Classes {
		if inList(c.Audiences, a) {
			return true
		}
	}
	return false
}

// Reopens lists the classes a credential with these audiences may read.
func (o OwnerOnly) Reopens(audiences []string) []Reopen {
	var out []Reopen
	for _, c := range o.Classes {
		for _, a := range audiences {
			if inList(c.Audiences, a) {
				out = append(out, Reopen{Class: c.Name, Accounts: c.Accounts, DMAccounts: c.DMAccounts})
				break
			}
		}
	}
	return out
}

// ClassesHash identifies a class configuration: what decides an event's class
// (names, order, platforms, match), not who reads it. When it changes, stored
// classes are worked out again.
func ClassesHash(classes []DataClass) string {
	type rule struct {
		Name, Match string
		Platforms   []string
	}
	rules := make([]rule, len(classes))
	for i, c := range classes {
		rules[i] = rule{c.Name, c.Match, c.Platforms}
	}
	b, _ := json.Marshal(rules)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// ClassifyFunc returns an event's class ("" for none). It must be quick and
// must not touch the store: it runs inside the append transaction.
type ClassifyFunc func(m event.Message) string

const classesSchema = `
-- Each classified event's data class (owner_only.classes); '' when none took
-- it. Kept for events of the classes' platforms only.
CREATE TABLE IF NOT EXISTS event_classes (
    event_id TEXT PRIMARY KEY,
    class    TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_event_classes_class ON event_classes(class, event_id);
CREATE TABLE IF NOT EXISTS class_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
`

type classifier struct {
	mu        sync.RWMutex
	fn        ClassifyFunc
	platforms map[string]bool
}

// SetClassifier installs the data-class rules: every event of platforms that
// is stored or seen from now on is classified as it is appended. hash names
// the rules (ClassesHash); when it differs from the stored one, the stored
// classes are cleared and BackfillClasses works them out again. Until then an
// unclassified event has no class, which re-opens nothing (fail closed).
func (s *Store) SetClassifier(ctx context.Context, hash string, platforms []string, fn ClassifyFunc) error {
	if _, err := s.db.ExecContext(ctx, classesSchema); err != nil {
		return fmt.Errorf("classes schema: %w", err)
	}
	var stored string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM class_meta WHERE key = 'hash'`).Scan(&stored)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if stored != hash {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		for _, q := range []string{`DELETE FROM event_classes`, `DELETE FROM class_meta`} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO class_meta(key, value) VALUES ('hash', ?), ('backfill_rowid', '0')`, hash); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	p := map[string]bool{}
	for _, x := range platforms {
		p[x] = true
	}
	s.classes.mu.Lock()
	s.classes.fn, s.classes.platforms = fn, p
	s.classes.mu.Unlock()
	return nil
}

// classifyIn records m's class in tx; replace overwrites an earlier one (a
// placeholder's real content), otherwise the first classification stands.
func (s *Store) classifyIn(ctx context.Context, tx *sql.Tx, id string, m event.Message, replace bool) error {
	s.classes.mu.RLock()
	fn, ok := s.classes.fn, s.classes.platforms[m.Platform]
	s.classes.mu.RUnlock()
	if fn == nil || !ok {
		return nil
	}
	verb := "INSERT OR IGNORE"
	if replace {
		verb = "INSERT OR REPLACE"
	} else {
		var have int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_classes WHERE event_id = ?`, id).Scan(&have); err != nil || have > 0 {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, verb+` INTO event_classes(event_id, class) VALUES (?, ?)`, id, fn(m))
	return err
}

// EventClass returns an event's data class: "" when it has none or is not
// classified yet.
func (s *Store) EventClass(ctx context.Context, id string) string {
	var c string
	if err := s.roDB.QueryRowContext(ctx, `SELECT class FROM event_classes WHERE event_id = ?`, id).Scan(&c); err != nil {
		return ""
	}
	return c
}

// BackfillClasses classifies stored events of the classes' platforms that have
// no class row yet, oldest first, batch at a time, resuming where it stopped.
// It returns how many it classified when there is nothing left.
func (s *Store) BackfillClasses(ctx context.Context, batch int) (int, error) {
	s.classes.mu.RLock()
	fn, platforms := s.classes.fn, s.classes.platforms
	s.classes.mu.RUnlock()
	if fn == nil || len(platforms) == 0 {
		return 0, nil
	}
	if batch <= 0 {
		batch = 500
	}
	ps := make([]any, 0, len(platforms))
	for p := range platforms {
		ps = append(ps, p)
	}
	total := 0
	for ctx.Err() == nil {
		var from int64
		var v string
		if err := s.db.QueryRowContext(ctx, `SELECT value FROM class_meta WHERE key = 'backfill_rowid'`).Scan(&v); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return total, nil // done
			}
			return total, err
		}
		fmt.Sscan(v, &from)
		args := append(append([]any{}, ps...), from, batch)
		rows, err := s.roDB.QueryContext(ctx, `SELECT rowid, body FROM messages WHERE platform IN (`+placeholders(len(ps))+`) AND rowid > ? ORDER BY rowid LIMIT ?`, args...)
		if err != nil {
			return total, err
		}
		var msgs []event.Message
		last := from
		for rows.Next() {
			var rowid int64
			var body string
			if err := rows.Scan(&rowid, &body); err != nil {
				rows.Close()
				return total, err
			}
			last = rowid
			var m event.Message
			if json.Unmarshal([]byte(body), &m) == nil {
				msgs = append(msgs, m)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, err
		}
		if err := s.AttachRaw(ctx, msgs); err != nil {
			return total, err
		}
		classes := make([]string, len(msgs))
		for i, m := range msgs {
			classes[i] = fn(m)
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return total, err
		}
		for i, m := range msgs {
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO event_classes(event_id, class) VALUES (?, ?)`, m.ID, classes[i]); err != nil {
				tx.Rollback()
				return total, err
			}
		}
		next := fmt.Sprint(last)
		q := `UPDATE class_meta SET value = ? WHERE key = 'backfill_rowid'`
		if last == from {
			q, next = `DELETE FROM class_meta WHERE key = 'backfill_rowid' AND value = ?`, v
		}
		if _, err := tx.ExecContext(ctx, q, next); err != nil {
			tx.Rollback()
			return total, err
		}
		if err := tx.Commit(); err != nil {
			return total, err
		}
		total += len(msgs)
	}
	return total, ctx.Err()
}
