package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// RoleScoped is a subscriber credential: it reads only what its scope admits.
const RoleScoped = "scoped"

// Subscriber is one scoped credential: a consumer (an agent, a tool) that may
// read only the events its scope admits. The daemon keeps the SHA-256 of the
// credential, never the credential itself, so the subscribers file names who
// may read what without holding anything that grants it.
type Subscriber struct {
	Name        string      `json:"name"`
	TokenSHA256 string      `json:"token_sha256"`
	Scope       store.Scope `json:"scope"`
	// Budget caps the subscriber's decision-model calls (internal/watch);
	// none: watch.DefaultBudget.
	Budget *watch.Budget `json:"budget,omitempty"`
	// ContextFiles are the context files (path patterns relative to the
	// daemon's -watch-context-dir) its decision models may be given.
	ContextFiles []string `json:"context_files,omitempty"`
	// Owner marks a credential only the owner's own turns hold: it alone sees
	// what the file's owner_only names. Every other credential has those
	// events excluded from its scope (store.Scope.Hidden), whatever its
	// accounts say.
	Owner bool `json:"owner,omitempty"`
	// Watch false keeps the credential off the watch endpoints and out of the
	// broker's grants: a lane's read credential, which must neither edit
	// watchers nor spend decision budget. Absent: allowed.
	Watch *bool `json:"watch,omitempty"`
	// SendAs lists the accounts this subscriber may send as
	// (POST /accounts/<account>/send|edit|react|file, sendas.go): exact
	// account ids. The daemon allows only accounts a bot may send as.
	SendAs []string `json:"send_as,omitempty"`
	// Audiences name parts of the owner-only marking this (non-owner)
	// credential may read (owner_only.audiences): a spouse's lane reading the
	// owner's personal mailbox, say. Each must be defined in the file.
	Audiences []string `json:"audiences,omitempty"`
	// Reader makes this a named read credential: it reads exactly what the
	// read credential reads (every read endpoint, query-sql included, with the
	// same redaction), but under its own name, so each reader can be given
	// out, audited and revoked on its own. It replaces handing the one shared
	// read credential to several clients. Only an owner credential whose
	// scope is every account may be a reader; it may not send, use watchers,
	// spend a budget or carry audiences.
	Reader bool `json:"reader,omitempty"`
	// WakeTo names the targets this credential may hand work to (POST
	// /wakes/<target>, wakes.go): an agent's runtime, by its wake_target.
	WakeTo []string `json:"wake_to,omitempty"`
	// WakeTarget makes this credential the runtime of an agent: it reads and
	// acknowledges the wakes posted for this target (GET /wakes). At most one
	// credential per target.
	WakeTarget string `json:"wake_target,omitempty"`
}

// actsOnly reports whether the subscriber exists only to act (send as an
// account, hand out or take wakes), so it may have no scope: it reads nothing.
func (s *Subscriber) actsOnly() bool {
	return len(s.SendAs) > 0 || len(s.WakeTo) > 0 || s.WakeTarget != ""
}

// watchAllowed reports whether the subscriber may use watchers and models.
func (s *Subscriber) watchAllowed() bool { return s.Watch == nil || *s.Watch }

// SubscribersFile is the -subscribers-file format.
type SubscribersFile struct {
	// OwnerOnly names the accounts, and the accounts' direct messages, that
	// only owner credentials may read.
	OwnerOnly   store.OwnerOnly `json:"owner_only,omitempty"`
	Subscribers []Subscriber    `json:"subscribers"`
}

// "bot" stays reserved: it named the retired bot credential's role.
var reservedNames = map[string]bool{RoleAdmin: true, RoleRead: true, "bot": true, RoleScoped: true, "local": true}

// LoadSubscribers reads and checks a private subscribers file.
func LoadSubscribers(path string) ([]Subscriber, error) {
	f, err := LoadSubscribersFile(path)
	if err != nil {
		return nil, err
	}
	return f.Subscribers, nil
}

// LoadSubscribersFile reads and checks a private subscribers file, keeping
// its owner-only marking (the data classes the daemon classifies events by).
func LoadSubscribersFile(path string) (SubscribersFile, error) {
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		return SubscribersFile{}, fmt.Errorf("subscribers %s: %w", path, err)
	}
	return ParseSubscribersFile(b)
}

// ParseSubscribers parses and checks a subscribers file's content: names are
// unique cursor-safe words, hashes are unique hex SHA-256 values, and every
// scope names its accounts.
func ParseSubscribers(b []byte) ([]Subscriber, error) {
	f, err := ParseSubscribersFile(b)
	if err != nil {
		return nil, err
	}
	return f.Subscribers, nil
}

// ParseSubscribersFile is ParseSubscribers keeping the whole file.
func ParseSubscribersFile(b []byte) (SubscribersFile, error) {
	var f SubscribersFile
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return SubscribersFile{}, fmt.Errorf("subscribers: %w", err)
	}
	if err := f.OwnerOnly.Validate(); err != nil {
		return SubscribersFile{}, fmt.Errorf("subscribers: %w", err)
	}
	if _, _, err := watch.CompileClasses(f.OwnerOnly.Classes); err != nil {
		return SubscribersFile{}, fmt.Errorf("subscribers: owner_only: %w", err)
	}
	names, hashes, targets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for i, s := range f.Subscribers {
		if !validName(s.Name) || reservedNames[s.Name] {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d]: name %q: 1-64 letters, digits, '.', '_' or '-', and not a role name", i, s.Name)
		}
		h, err := hex.DecodeString(s.TokenSHA256)
		if err != nil || len(h) != sha256.Size {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: token_sha256 must be 64 hex digits", i, s.Name)
		}
		f.Subscribers[i].TokenSHA256 = strings.ToLower(s.TokenSHA256)
		if names[s.Name] || hashes[f.Subscribers[i].TokenSHA256] {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: duplicate name or credential", i, s.Name)
		}
		names[s.Name], hashes[f.Subscribers[i].TokenSHA256] = true, true
		if len(s.Scope.Accounts) == 0 && s.actsOnly() {
			// No scope: it reads nothing (an empty accounts list matches no account).
		} else if err := s.Scope.Validate(); err != nil {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: %w", i, s.Name, err)
		}
		for _, t := range append(append([]string{}, s.WakeTo...), s.WakeTarget) {
			if t != "" && !validName(t) {
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: wake target %q: 1-64 letters, digits, '.', '_' or '-'", i, s.Name, t)
			}
		}
		if s.WakeTarget != "" {
			if targets[s.WakeTarget] {
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: wake_target %q has another runtime already", i, s.Name, s.WakeTarget)
			}
			targets[s.WakeTarget] = true
		}
		if s.Reader {
			sc := s.Scope
			all := len(sc.Accounts) == 1 && sc.Accounts[0] == "*" && len(sc.Platforms) == 0 && len(sc.Chats) == 0 &&
				len(sc.ExcludeChats) == 0 && len(sc.ExcludeAccounts) == 0 && len(sc.ExcludeDMAccounts) == 0
			switch {
			case !s.Owner || !all:
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: a reader reads everything: it must be the owner's, with scope accounts [\"*\"] and nothing else", i, s.Name)
			case s.actsOnly() || len(s.Audiences) > 0 || s.Budget != nil || len(s.ContextFiles) > 0 || s.watchAllowed():
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: a reader only reads: no send_as, wake_to, wake_target, audiences, budget or context_files, and watch false", i, s.Name)
			}
		}
		if s.Owner && len(s.Audiences) > 0 {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: audiences is for credentials that are not the owner's", i, s.Name)
		}
		if !s.Owner {
			hidden, err := f.OwnerOnly.For(s.Audiences)
			if err != nil {
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: %w", i, s.Name, err)
			}
			f.Subscribers[i].Scope = s.Scope.Hidden(hidden)
			f.Subscribers[i].Scope.Reopen = f.OwnerOnly.Reopens(s.Audiences)
		}
		if b := s.Budget; b != nil && (b.CallsPerMinute < 0 || b.CallsPerDay < 0 || b.USDPerDay < 0 || b.USDPerMonth < 0) {
			return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: budget values are not negative", i, s.Name)
		}
		for _, pat := range s.ContextFiles {
			if _, err := path.Match(pat, ""); err != nil || pat == "" || strings.HasPrefix(pat, "/") || strings.Contains(pat, "..") {
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: context_files %q: a relative path pattern", i, s.Name, pat)
			}
		}
		for _, a := range s.SendAs {
			if p, id, ok := strings.Cut(a, ":"); !ok || p == "" || id == "" || strings.ContainsAny(a, "*/ ") {
				return SubscribersFile{}, fmt.Errorf("subscribers[%d] %s: send_as %q: an exact account id, <platform>:<id>", i, s.Name, a)
			}
		}
	}
	return f, nil
}

func validName(name string) bool {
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

// matchSubscriber returns the subscriber whose credential this is. It compares
// against every entry in constant time.
func matchSubscriber(credential string, subs []Subscriber) (*Subscriber, bool) {
	if credential == "" || len(subs) == 0 {
		return nil, false
	}
	sum := sha256.Sum256([]byte(credential))
	got := []byte(hex.EncodeToString(sum[:]))
	var found *Subscriber
	for i := range subs {
		if subtle.ConstantTimeCompare(got, []byte(subs[i].TokenSHA256)) == 1 {
			found = &subs[i]
		}
	}
	return found, found != nil
}

// scopedPath reports whether a scoped credential may reach a request. Every
// endpoint listed here applies the caller's scope; anything else (SQL, core
// network, coverage, administration, sends, the bot endpoints) is refused until
// it does.
func scopedPath(r *http.Request) bool {
	// Watchers, models, outcomes, dead letters and the context note: each acts
	// only on the caller's own subscriber (watch.go).
	if watchPath(r) {
		return true
	}
	if r.Method == http.MethodPost {
		return r.URL.Path == "/feed/ack"
	}
	if r.Method != http.MethodGet {
		return false
	}
	switch r.URL.Path {
	case "/feed", "/feed/cursors", "/accounts", "/events", "/chats", "/read", "/message", "/mail/thread", "/search",
		"/grep", "/mentions", "/people/resolve":
		return true
	}
	// /media/{id}, /media/{id}/meta and /media/{id}/text check that the attachment's event is in scope.
	if rest, ok := strings.CutPrefix(r.URL.Path, "/media/"); ok && rest != "" {
		id, tail, _ := strings.Cut(rest, "/")
		return id != "" && (tail == "" || tail == "meta" || tail == "text")
	}
	return false
}

// serveScoped applies a subscriber credential's rules.
func serveScoped(w http.ResponseWriter, r *http.Request, next http.Handler, sub *Subscriber) {
	if r.Method == http.MethodGet && r.URL.Path == "/capabilities" {
		// The owner-only exclusions are not shown: a guest need not learn which
		// accounts the owner keeps to himself.
		scope := sub.Scope
		scope.ExcludeAccounts, scope.ExcludeDMAccounts = nil, nil
		writeJSON(w, Capabilities{Role: RoleScoped, Subscriber: sub.Name, Scope: &scope, OwnerOnlyHidden: !sub.Owner,
			Audiences: sub.Audiences, SendAs: sub.SendAs, WakeTo: sub.WakeTo, WakeTarget: sub.WakeTarget})
		return
	}
	if wakePath(r) {
		r.Body = http.MaxBytesReader(w, r.Body, maxWakeBody)
		scope := sub.Scope
		ctx := withPrincipal(r.Context(), principal{Name: sub.Name, Scope: &scope, WakeTo: sub.WakeTo, WakeTarget: sub.WakeTarget, Wakes: true})
		next.ServeHTTP(w, r.WithContext(ctx))
		return
	}
	if conversationPath(r) {
		if len(sub.SendAs) == 0 {
			http.Error(w, "this subscriber acts as no account (send_as)", http.StatusForbidden)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
		scope := sub.Scope
		ctx := withSendAs(withPrincipal(r.Context(), principal{Name: sub.Name, Scope: &scope, WakeTarget: sub.WakeTarget}), sub.SendAs)
		next.ServeHTTP(w, r.WithContext(ctx))
		return
	}
	if account, action, ok := sendAsPath(r); ok {
		if !slices.Contains(sub.SendAs, account) {
			http.Error(w, "this subscriber may not send as "+account+" (send_as)", http.StatusForbidden)
			return
		}
		limit := int64(1 << 20)
		if action == "file" {
			limit = MaxBotFile + 1<<20
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		scope := sub.Scope
		ctx := withSendAs(withPrincipal(r.Context(), principal{Name: sub.Name, Scope: &scope, WakeTarget: sub.WakeTarget}), sub.SendAs)
		next.ServeHTTP(w, r.WithContext(ctx))
		return
	}
	if len(sub.Scope.Accounts) == 0 && sub.actsOnly() && scopedPath(r) {
		http.Error(w, "this credential only acts (send_as, wakes): it reads nothing", http.StatusForbidden)
		return
	}
	if !scopedPath(r) || (watchPath(r) && !sub.watchAllowed()) {
		http.Error(w, "a subscriber credential reaches only the scoped read endpoints", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	scope := sub.Scope
	next.ServeHTTP(w, r.WithContext(withPrincipal(r.Context(), principal{Name: sub.Name, Scope: &scope})))
}

// WatchGrants are the subscribers' grants for the watch service: each one's
// scope, decision budget and context files.
func WatchGrants(subs []Subscriber) map[string]watch.Grant {
	out := map[string]watch.Grant{}
	for _, s := range subs {
		if !s.watchAllowed() {
			continue
		}
		scope := s.Scope
		g := watch.Grant{Scope: &scope, ContextFiles: s.ContextFiles}
		if s.Budget != nil {
			g.Budget = *s.Budget
		}
		out[s.Name] = g
	}
	return out
}
