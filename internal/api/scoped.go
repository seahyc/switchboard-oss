package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
	"github.com/seahyc/switchboard-oss/internal/store"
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
}

// SubscribersFile is the -subscribers-file format.
type SubscribersFile struct {
	Subscribers []Subscriber `json:"subscribers"`
}

var reservedNames = map[string]bool{RoleAdmin: true, RoleRead: true, RoleBot: true, RoleScoped: true, "local": true}

// LoadSubscribers reads and checks a private subscribers file.
func LoadSubscribers(path string) ([]Subscriber, error) {
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		return nil, fmt.Errorf("subscribers %s: %w", path, err)
	}
	return ParseSubscribers(b)
}

// ParseSubscribers parses and checks a subscribers file's content: names are
// unique cursor-safe words, hashes are unique hex SHA-256 values, and every
// scope names its accounts.
func ParseSubscribers(b []byte) ([]Subscriber, error) {
	var f SubscribersFile
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("subscribers: %w", err)
	}
	names, hashes := map[string]bool{}, map[string]bool{}
	for i, s := range f.Subscribers {
		if !validName(s.Name) || reservedNames[s.Name] {
			return nil, fmt.Errorf("subscribers[%d]: name %q: 1-64 letters, digits, '.', '_' or '-', and not a role name", i, s.Name)
		}
		h, err := hex.DecodeString(s.TokenSHA256)
		if err != nil || len(h) != sha256.Size {
			return nil, fmt.Errorf("subscribers[%d] %s: token_sha256 must be 64 hex digits", i, s.Name)
		}
		f.Subscribers[i].TokenSHA256 = strings.ToLower(s.TokenSHA256)
		if names[s.Name] || hashes[f.Subscribers[i].TokenSHA256] {
			return nil, fmt.Errorf("subscribers[%d] %s: duplicate name or credential", i, s.Name)
		}
		names[s.Name], hashes[f.Subscribers[i].TokenSHA256] = true, true
		if err := s.Scope.Validate(); err != nil {
			return nil, fmt.Errorf("subscribers[%d] %s: %w", i, s.Name, err)
		}
	}
	return f.Subscribers, nil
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
	if r.Method == http.MethodPost {
		return r.URL.Path == "/feed/ack"
	}
	if r.Method != http.MethodGet {
		return false
	}
	switch r.URL.Path {
	case "/feed", "/feed/cursors", "/accounts", "/events", "/chats", "/read", "/message", "/search",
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
		scope := sub.Scope
		writeJSON(w, Capabilities{Role: RoleScoped, Subscriber: sub.Name, Scope: &scope})
		return
	}
	if !scopedPath(r) {
		http.Error(w, "a subscriber credential reaches only the scoped read endpoints", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	scope := sub.Scope
	next.ServeHTTP(w, r.WithContext(withPrincipal(r.Context(), principal{Name: sub.Name, Scope: &scope})))
}
