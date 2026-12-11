package store

import (
	"context"
	"strings"
	"time"
)

// personScanChats bounds how many of a sender's chats are checked against a
// scope, and personMentionWindow how far back mentions are looked for.
const (
	personScanChats     = 500
	personMentionWindow = 180 * 24 * time.Hour
)

// SenderInScope reports whether an in-scope message is from ref or mentions
// it: the evidence a scoped subscriber needs before it may learn of a person.
// A message counts when a chat it is in has been seen through an account in
// scope (chat_accounts, which covers sightings) and the chat passes the scope's
// chat filters.
func (s *Store) SenderInScope(ctx context.Context, ref SenderRef, scope *Scope) (bool, error) {
	if scope.Unrestricted() {
		return true, nil
	}
	if ref.Platform == "" || ref.SenderID == "" {
		return false, nil
	}
	chats, err := s.stringColumn(ctx,
		`SELECT DISTINCT chat_id FROM messages WHERE platform = ? AND sender_id = ? LIMIT ?`,
		ref.Platform, ref.SenderID, personScanChats)
	if err != nil {
		return false, err
	}
	if ok, err := s.anyChatInScope(ctx, chats, scope); ok || err != nil {
		return ok, err
	}
	// Mentions are stored as a JSON array of user ids.
	needle := `%"` + likeEscape(ref.SenderID) + `"%`
	chats, err = s.stringColumn(ctx,
		`SELECT DISTINCT chat_id FROM messages WHERE platform = ? AND ts >= ? AND mentions LIKE ? ESCAPE '\' LIMIT ?`,
		ref.Platform, time.Now().Add(-personMentionWindow).UTC().Format(time.RFC3339Nano), needle, personScanChats)
	if err != nil {
		return false, err
	}
	return s.anyChatInScope(ctx, chats, scope)
}

func (s *Store) anyChatInScope(ctx context.Context, chats []string, scope *Scope) (bool, error) {
	for _, c := range chats {
		ok, err := s.ChatInScope(ctx, c, scope)
		if ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

func (s *Store) stringColumn(ctx context.Context, q string, args ...any) ([]string, error) {
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// EventInScope reports whether scope admits the event: seen through an account
// in scope, in a chat in scope. Missing events are out of scope.
func (s *Store) EventInScope(ctx context.Context, eventID string, scope *Scope) (bool, error) {
	if scope.Unrestricted() {
		return true, nil
	}
	scope = s.BindScope(ctx, scope)
	m, ok, err := s.MessageByID(ctx, eventID)
	if err != nil || !ok {
		return false, err
	}
	if scope.AllowsEvent(eventID, m.Platform, m.ChatID, m.AccountID) {
		return true, nil
	}
	seen, err := s.Sightings(ctx, []string{eventID})
	if err != nil {
		return false, err
	}
	for _, sg := range seen[eventID] {
		if scope.AllowsEvent(eventID, sg.Platform, sg.ChatID, sg.AccountID) {
			return true, nil
		}
	}
	return false, nil
}
