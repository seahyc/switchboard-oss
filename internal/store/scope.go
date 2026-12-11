package store

import (
	"errors"
	"fmt"
	"strings"
)

// Scope is what one subscriber may see: the accounts whose sightings it
// receives, optionally narrowed to platforms and chats. A nil *Scope means no
// restriction (the administrator and read credentials).
//
// Accounts is required and is matched against the account an event was seen
// through ("<platform>:<self id>", the event's account_id): "*" is every
// account, "<platform>:*" every account of one platform, anything else one
// account exactly. An event is in scope when it was seen through an account in
// scope, its platform and chat pass Platforms and Chats (empty means any), and
// its chat is not in ExcludeChats.
type Scope struct {
	Accounts     []string `json:"accounts"`
	Platforms    []string `json:"platforms,omitempty"`
	Chats        []string `json:"chats,omitempty"`
	ExcludeChats []string `json:"exclude_chats,omitempty"`
}

// Validate reports a scope that would be ambiguous or empty.
func (sc Scope) Validate() error {
	if len(sc.Accounts) == 0 {
		return errors.New("scope: accounts is required (use \"*\" for every account)")
	}
	for _, a := range sc.Accounts {
		if a == "" {
			return errors.New("scope: empty account")
		}
		if strings.Contains(a, "*") && a != "*" && !(strings.HasSuffix(a, ":*") && strings.Count(a, "*") == 1 && len(a) > 2) {
			return fmt.Errorf("scope: account %q: a wildcard is \"*\" or \"<platform>:*\"", a)
		}
	}
	return nil
}

// AccountAllowed reports whether events seen through account are in scope.
func (sc *Scope) AccountAllowed(account string) bool {
	if sc == nil {
		return true
	}
	for _, a := range sc.Accounts {
		switch {
		case a == "*":
			return true
		case strings.HasSuffix(a, ":*"):
			if strings.HasPrefix(account, strings.TrimSuffix(a, "*")) {
				return true
			}
		case a == account:
			return true
		}
	}
	return false
}

// ChatAllowed applies the platform and chat filters (not the accounts).
func (sc *Scope) ChatAllowed(platform, chatID string) bool {
	if sc == nil {
		return true
	}
	if len(sc.Platforms) > 0 && !inList(sc.Platforms, platform) {
		return false
	}
	if len(sc.Chats) > 0 && !inList(sc.Chats, chatID) {
		return false
	}
	return !inList(sc.ExcludeChats, chatID)
}

// Allows reports whether an event of platform in chatID, seen through account,
// is in scope.
func (sc *Scope) Allows(platform, chatID, account string) bool {
	return sc.AccountAllowed(account) && sc.ChatAllowed(platform, chatID)
}

// accountSQL is the SQL condition on column for the scope's accounts, and its
// arguments. It never matches when the scope lists no account.
func (sc *Scope) accountSQL(column string) (string, []any) {
	var conds []string
	var args []any
	for _, a := range sc.Accounts {
		switch {
		case a == "*":
			return "1", nil
		case strings.HasSuffix(a, ":*"):
			prefix := strings.TrimSuffix(a, "*")
			conds = append(conds, fmt.Sprintf("substr(%s, 1, %d) = ?", column, len(prefix)))
			args = append(args, prefix)
		default:
			conds = append(conds, column+" = ?")
			args = append(args, a)
		}
	}
	if len(conds) == 0 {
		return "0", nil
	}
	return "(" + strings.Join(conds, " OR ") + ")", args
}

// chatSQL is the SQL condition for the platform and chat filters.
func (sc *Scope) chatSQL(platformCol, chatCol string) (string, []any) {
	var conds []string
	var args []any
	if len(sc.Platforms) > 0 {
		conds = append(conds, platformCol+" IN ("+placeholders(len(sc.Platforms))+")")
		for _, p := range sc.Platforms {
			args = append(args, p)
		}
	}
	if len(sc.Chats) > 0 {
		conds = append(conds, chatCol+" IN ("+placeholders(len(sc.Chats))+")")
		for _, c := range sc.Chats {
			args = append(args, c)
		}
	}
	if len(sc.ExcludeChats) > 0 {
		conds = append(conds, chatCol+" NOT IN ("+placeholders(len(sc.ExcludeChats))+")")
		for _, c := range sc.ExcludeChats {
			args = append(args, c)
		}
	}
	if len(conds) == 0 {
		return "1", nil
	}
	return strings.Join(conds, " AND "), args
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func inList(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// Unrestricted reports whether the scope admits every event: all accounts and
// no platform or chat filter. A nil scope is unrestricted.
func (sc *Scope) Unrestricted() bool {
	if sc == nil {
		return true
	}
	return inList(sc.Accounts, "*") && len(sc.Platforms) == 0 && len(sc.Chats) == 0 && len(sc.ExcludeChats) == 0
}

// HasPlatformAccount reports whether the scope admits some account of platform
// with no chat filter: what a platform-wide view (an organisation's directory)
// needs.
func (sc *Scope) HasPlatformAccount(platform string) bool {
	if sc == nil {
		return true
	}
	if len(sc.Chats) > 0 || (len(sc.Platforms) > 0 && !inList(sc.Platforms, platform)) {
		return false
	}
	for _, a := range sc.Accounts {
		if a == "*" || strings.HasPrefix(a, platform+":") {
			return true
		}
	}
	return false
}
