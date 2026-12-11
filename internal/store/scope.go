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
//
// ExcludeAccounts and ExcludeDMAccounts take events back out: a sighting
// through an account matching ExcludeAccounts is out of scope, and so is one
// through an account matching ExcludeDMAccounts in a direct-message chat. They
// carry the owner-only marking (OwnerOnly) to every credential that is not the
// owner's. Whether a chat is a DM is the store's to say (chats.chat_type): a
// scope the store has not bound treats every chat as a DM, so an unbound check
// fails closed.
type Scope struct {
	Accounts          []string `json:"accounts"`
	Platforms         []string `json:"platforms,omitempty"`
	Chats             []string `json:"chats,omitempty"`
	ExcludeChats      []string `json:"exclude_chats,omitempty"`
	ExcludeAccounts   []string `json:"exclude_accounts,omitempty"`
	ExcludeDMAccounts []string `json:"exclude_dm_accounts,omitempty"`

	isDM func(chatID string) bool
}

// OwnerOnly marks what only the owner's credentials may read: every event
// seen through Accounts, and direct messages seen through DMAccounts. Patterns
// are as in Scope.Accounts.
//
// Audiences open named parts of it to credentials that carry that audience
// (a spouse's lane, say): each grant lists patterns, every one of them written
// exactly as in Accounts or DMAccounts, and a credential with the audience no
// longer has those excluded. A grant cannot reach beyond the owner-only
// marking, and the credential's own scope still bounds what it reads.
type OwnerOnly struct {
	Accounts   []string                  `json:"accounts,omitempty"`
	DMAccounts []string                  `json:"dm_accounts,omitempty"`
	Audiences  map[string]OwnerOnlyGrant `json:"audiences,omitempty"`
}

// OwnerOnlyGrant is the part of the owner-only marking an audience may read.
type OwnerOnlyGrant struct {
	Accounts   []string `json:"accounts,omitempty"`
	DMAccounts []string `json:"dm_accounts,omitempty"`
}

// Validate checks the patterns, and that every audience grant names only
// owner-only patterns.
func (o OwnerOnly) Validate() error {
	for _, a := range append(append([]string{}, o.Accounts...), o.DMAccounts...) {
		if err := validPattern(a); err != nil {
			return fmt.Errorf("owner_only: %w", err)
		}
	}
	for name, g := range o.Audiences {
		if !validAudience(name) {
			return fmt.Errorf("owner_only: audience %q: 1-64 letters, digits, '.', '_' or '-'", name)
		}
		if len(g.Accounts) == 0 && len(g.DMAccounts) == 0 {
			return fmt.Errorf("owner_only: audience %q grants nothing", name)
		}
		for _, a := range g.Accounts {
			if !inList(o.Accounts, a) {
				return fmt.Errorf("owner_only: audience %q: %q is not one of owner_only.accounts", name, a)
			}
		}
		for _, a := range g.DMAccounts {
			if !inList(o.DMAccounts, a) {
				return fmt.Errorf("owner_only: audience %q: %q is not one of owner_only.dm_accounts", name, a)
			}
		}
	}
	return nil
}

// For returns the owner-only marking as it applies to a credential with these
// audiences: without the patterns their grants open. An unknown audience is an
// error, so a typo never silently grants or hides.
func (o OwnerOnly) For(audiences []string) (OwnerOnly, error) {
	open := OwnerOnlyGrant{}
	for _, a := range audiences {
		g, ok := o.Audiences[a]
		if !ok {
			return OwnerOnly{}, fmt.Errorf("audience %q is not in owner_only.audiences", a)
		}
		open.Accounts = append(open.Accounts, g.Accounts...)
		open.DMAccounts = append(open.DMAccounts, g.DMAccounts...)
	}
	out := OwnerOnly{}
	for _, a := range o.Accounts {
		if !inList(open.Accounts, a) {
			out.Accounts = append(out.Accounts, a)
		}
	}
	for _, a := range o.DMAccounts {
		if !inList(open.DMAccounts, a) {
			out.DMAccounts = append(out.DMAccounts, a)
		}
	}
	return out, nil
}

func validAudience(name string) bool {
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

// Hidden returns sc with the owner-only events excluded.
func (sc Scope) Hidden(o OwnerOnly) Scope {
	sc.ExcludeAccounts = append(append([]string{}, sc.ExcludeAccounts...), o.Accounts...)
	sc.ExcludeDMAccounts = append(append([]string{}, sc.ExcludeDMAccounts...), o.DMAccounts...)
	return sc
}

func validPattern(a string) error {
	if a == "" {
		return errors.New("empty account")
	}
	if strings.Contains(a, "*") && a != "*" && !(strings.HasSuffix(a, ":*") && strings.Count(a, "*") == 1 && len(a) > 2) {
		return fmt.Errorf("account %q: a wildcard is \"*\" or \"<platform>:*\"", a)
	}
	return nil
}

func matchAccount(patterns []string, account string) bool {
	for _, a := range patterns {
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

// Validate reports a scope that would be ambiguous or empty.
func (sc Scope) Validate() error {
	if len(sc.Accounts) == 0 {
		return errors.New("scope: accounts is required (use \"*\" for every account)")
	}
	for _, a := range append(append(append([]string{}, sc.Accounts...), sc.ExcludeAccounts...), sc.ExcludeDMAccounts...) {
		if err := validPattern(a); err != nil {
			return fmt.Errorf("scope: %w", err)
		}
	}
	return nil
}

// AccountAllowed reports whether events seen through account are in scope.
func (sc *Scope) AccountAllowed(account string) bool {
	if sc == nil {
		return true
	}
	return matchAccount(sc.Accounts, account) && !matchAccount(sc.ExcludeAccounts, account)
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
	if !sc.AccountAllowed(account) || !sc.ChatAllowed(platform, chatID) {
		return false
	}
	return !sc.dmExcluded(chatID, account)
}

// dmExcluded reports a DM seen through an ExcludeDMAccounts account. Unbound
// (no chat types known): every chat counts as a DM.
func (sc *Scope) dmExcluded(chatID, account string) bool {
	if sc == nil || !matchAccount(sc.ExcludeDMAccounts, account) {
		return false
	}
	return sc.isDM == nil || sc.isDM(chatID)
}

// Bind returns a copy of the scope that asks isDM whether a chat is a direct
// message (nil scope stays nil).
func (sc *Scope) Bind(isDM func(chatID string) bool) *Scope {
	if sc == nil {
		return nil
	}
	c := *sc
	c.isDM = isDM
	return &c
}

// accountSQL is the SQL condition on column for the scope's accounts, and its
// arguments. It never matches when the scope lists no account.
func (sc *Scope) accountSQL(column string) (string, []any) {
	inc, args := patternSQL(sc.Accounts, column)
	if len(sc.ExcludeAccounts) == 0 {
		return inc, args
	}
	exc, eargs := patternSQL(sc.ExcludeAccounts, column)
	return "(" + inc + " AND NOT " + exc + ")", append(args, eargs...)
}

// exclusionSQL is the condition that keeps DMs seen through ExcludeDMAccounts
// out: for a row with this account and chat column.
func (sc *Scope) exclusionSQL(accountCol, chatCol string) (string, []any) {
	if sc == nil || len(sc.ExcludeDMAccounts) == 0 {
		return "1", nil
	}
	// Fail closed: a chat counts as a DM unless the index gives it another
	// type (an empty or missing type is a DM).
	acc, args := patternSQL(sc.ExcludeDMAccounts, accountCol)
	return "NOT (" + acc + " AND " + chatCol + " NOT IN (SELECT chat_id FROM chats WHERE chat_type NOT IN ('dm', '')))", args
}

// patternSQL matches column against account patterns; it never matches for
// none.
func patternSQL(patterns []string, column string) (string, []any) {
	var conds []string
	var args []any
	for _, a := range patterns {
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
	return inList(sc.Accounts, "*") && len(sc.Platforms) == 0 && len(sc.Chats) == 0 && len(sc.ExcludeChats) == 0 &&
		len(sc.ExcludeAccounts) == 0 && len(sc.ExcludeDMAccounts) == 0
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
	if inList(sc.ExcludeAccounts, "*") || inList(sc.ExcludeAccounts, platform+":*") {
		return false
	}
	for _, a := range sc.Accounts {
		if a == "*" || strings.HasPrefix(a, platform+":") {
			return true
		}
	}
	return false
}
