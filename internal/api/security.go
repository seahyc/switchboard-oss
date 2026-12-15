package api

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// Policy separates archive readers from administration and outbound actions.
type Policy struct {
	AdminToken    string
	ReadToken     string
	AllowOutbound bool
	// Outbound limits who can be written to and how often, once AllowOutbound is
	// set. Nil applies no recipient list and no rate cap.
	Outbound *OutboundGuard
	// BotToken is the bot credential: it may only read the bot inbox and act as
	// a connector's own bot (the /bot/ endpoints), never read the archive or act
	// as the user. Empty disables it.
	BotToken string
	// BotOutbound caps what is sent as a bot (POST /bot/send, /bot/file,
	// /bot/edit and /bot/react), separately from the user's own sends. Its
	// recipient list is not used: who a bot may write to is the daemon's bot
	// allow list (daemon.Config.BotAllow, -bot-allow-file). Nil applies no cap.
	BotOutbound *OutboundGuard
	// Subscribers are scoped read credentials (scoped.go): each reads only the
	// events of its accounts, platforms and chats, through the endpoints that
	// apply a scope, and nothing else.
	Subscribers []Subscriber
	// ShowSensitiveToReaders turns off the read credential's redaction of
	// one-time codes, card numbers and NRIC/FINs (see redact.go). Off by
	// default: the zero Policy redacts.
	ShowSensitiveToReaders bool
}

// Capabilities is what GET /capabilities reports for the presented credential.
// Clients use it to decide which actions to offer: the MCP adapter lists its
// send tools only when Role is "admin" and Outbound is true.
type Capabilities struct {
	Role     string `json:"role"`     // "read", "admin", "bot" or "scoped"
	Outbound bool   `json:"outbound"` // the daemon accepts outbound actions from this credential
	// Subscriber and Scope name a scoped credential and what it may read.
	Subscriber string       `json:"subscriber,omitempty"`
	Scope      *store.Scope `json:"scope,omitempty"`
	// OwnerOnlyHidden: the owner-only accounts and DMs are out of this
	// credential's reach (the subscribers file's owner_only).
	OwnerOnlyHidden bool `json:"owner_only_hidden,omitempty"`
	// Audiences: the parts of the owner-only marking this credential may
	// read anyway (owner_only.audiences), by name only.
	Audiences []string `json:"audiences,omitempty"`
	// SendAs, WakeTo and WakeTarget: the accounts this credential acts as and
	// its wake rights, so a runtime learns its own account and target.
	SendAs     []string `json:"send_as,omitempty"`
	WakeTo     []string `json:"wake_to,omitempty"`
	WakeTarget string   `json:"wake_target,omitempty"`
}

const (
	RoleRead  = "read"
	RoleAdmin = "admin"
	RoleBot   = "bot"
)

// botPath reports whether a request is one of the bot endpoints, and whether
// it acts (sends or reacts) rather than reads.
func botPath(r *http.Request) (bot, acts bool) {
	switch {
	case r.Method == http.MethodGet && (r.URL.Path == "/bot/inbox" || r.URL.Path == "/bot/identity"):
		return true, false
	case r.Method == http.MethodPost && (r.URL.Path == "/bot/send" || r.URL.Path == "/bot/edit" || r.URL.Path == "/bot/react" || r.URL.Path == "/bot/file" || r.URL.Path == "/bot/request" || r.URL.Path == "/bot/task"):
		return true, true
	}
	return false, false
}

func ValidateListenAddr(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("API address: %w", err)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("API must bind to a loopback IP or localhost")
	}
	return nil
}

func tokenEqual(got, want string) bool {
	return want != "" && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

// adminReadPath reports whether a GET needs the administrator credential even
// though it changes nothing here:
//   - /group-invite returns a live join link: whoever holds it can add
//     strangers to the user's groups, which is more than reading the archive;
//   - /auth/status describes connector sessions;
//   - /instagram/* and /x/* browse live as the user's logged-in accounts, so a
//     reader could drive lookups that platforms treat as abuse.
func adminReadPath(r *http.Request) bool {
	p := r.URL.Path
	return p == "/group-invite" || p == "/auth/status" ||
		strings.HasPrefix(p, "/instagram/") || strings.HasPrefix(p, "/x/")
}

// outboundPath reports whether a request writes to other people.
func outboundPath(r *http.Request) bool {
	switch r.URL.Path {
	case "/send", "/send_media", "/react", "/start_chat", "/tap_button", "/vote_poll":
		return true
	case "/group-invite":
		return r.URL.Query().Get("reset") == "true"
	}
	return false
}

func SecureHandler(next http.Handler, policy Policy) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Responses hold private messages: never cache, sniff, frame or run them.
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; sandbox")
		h.Set("Referrer-Policy", "no-referrer")
		// Browsers mark cross-site requests; no client of this API is a web page.
		if site := r.Header.Get("Sec-Fetch-Site"); r.Header.Get("Origin") != "" || (site != "" && site != "none") {
			http.Error(w, "browser origins are not allowed", http.StatusForbidden)
			return
		}
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.Trim(host, "[]")
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			http.Error(w, "invalid API host", http.StatusForbidden)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		admin := tokenEqual(credential, policy.AdminToken)
		botCred := !admin && tokenEqual(credential, policy.BotToken)
		reader := admin || tokenEqual(credential, policy.ReadToken)
		readerName := RoleRead // a named reader (Subscriber.Reader) reads as the read credential, under its own name
		if !(reader || botCred) && strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			if sub, ok := matchSubscriber(credential, policy.Subscribers); ok && sub.Reader {
				reader, readerName = true, sub.Name
			} else if ok {
				h := next
				if _, _, asAccount := sendAsPath(r); !policy.ShowSensitiveToReaders && !asAccount && !wakePath(r) && !ownConfigPath(r) {
					// A subscriber is a reader too. Not redacted: what a bot account
					// receives (its inbox, read as that account), the wakes handed
					// to a runtime, which must reach it as they were written, and its
					// own watchers, models and context (ownConfigPath).
					h = redacted(next)
				}
				serveScoped(w, r, h, sub)
				return
			}
		}
		if !(reader || botCred) || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "API credential required", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/capabilities" {
			caps := Capabilities{Role: RoleRead}
			if readerName != RoleRead {
				caps.Subscriber = readerName
			}
			if admin {
				caps = Capabilities{Role: RoleAdmin, Outbound: policy.AllowOutbound}
			} else if botCred {
				caps = Capabilities{Role: RoleBot}
			}
			writeJSON(w, caps)
			return
		}
		if bot, _ := botPath(r); bot && readerName != RoleRead {
			// The bot endpoints are the bot's; a named reader is a client's view of the archive.
			http.Error(w, "a named reader reaches only the archive's read endpoints", http.StatusForbidden)
			return
		}
		if bot, acts := botPath(r); bot || botCred {
			// The read credential may read the bot inbox; like every other read it is redacted.
			serveBot(w, r, next, policy, bot, acts, admin || botCred, !admin && !botCred && !policy.ShowSensitiveToReaders)
			return
		}
		outbound := outboundPath(r)
		readOnly := r.Method == http.MethodGet && !adminReadPath(r)
		if r.Method == http.MethodPost && (r.URL.Path == "/query-sql" || r.URL.Path == "/feed/ack") {
			// query-sql only reads; feed/ack writes only the caller's own cursor.
			readOnly = true
		}
		if (!readOnly || outbound) && !admin {
			http.Error(w, "administrative credential required", http.StatusForbidden)
			return
		}
		if outbound && !policy.AllowOutbound {
			http.Error(w, "outbound actions are disabled", http.StatusForbidden)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		name := readerName
		if admin {
			name = RoleAdmin
		}
		ctx := withPrincipal(r.Context(), principal{Name: name})
		if !admin && name != RoleRead {
			ctx = withSendAs(ctx, []string{}) // a named reader sends as nothing
		}
		r = r.WithContext(ctx)
		if outbound && policy.Outbound != nil {
			recipient, err := outboundRecipient(r)
			if err != nil {
				http.Error(w, "outbound request: "+err.Error(), http.StatusBadRequest)
				return
			}
			if !policy.Outbound.Allowed(recipient) {
				http.Error(w, "recipient is not in the outbound allow list", http.StatusForbidden)
				return
			}
			if wait, ok := policy.Outbound.Take(); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
				http.Error(w, "outbound rate cap reached", http.StatusTooManyRequests)
				return
			}
		}
		if !admin && !policy.ShowSensitiveToReaders {
			serveRedacted(w, r, next)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// serveBot applies the bot credential's rules: it reaches the bot endpoints and
// nothing else; acting as the bot needs the bot or administrator credential and
// is rate-capped on its own.
func serveBot(w http.ResponseWriter, r *http.Request, next http.Handler, policy Policy, bot, acts, mayAct, redact bool) {
	if !bot {
		http.Error(w, "the bot credential reaches only the bot endpoints", http.StatusForbidden)
		return
	}
	limit := int64(1 << 20)
	if r.URL.Path == "/bot/file" {
		limit = MaxBotFile + 1<<20 // the file and its form fields
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	if acts {
		if !mayAct {
			http.Error(w, "bot or administrative credential required", http.StatusForbidden)
			return
		}
		if policy.BotOutbound != nil {
			if wait, ok := policy.BotOutbound.Take(); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
				http.Error(w, "bot rate cap reached", http.StatusTooManyRequests)
				return
			}
		}
	}
	if redact {
		serveRedacted(w, r, next)
		return
	}
	next.ServeHTTP(w, r)
}

// outboundRecipient names who an outbound request writes to: the chat id for
// actions in an existing chat, or "<platform>:<identifier>" for start_chat. It
// reads the JSON body and puts it back for the handler.
func outboundRecipient(r *http.Request) (string, error) {
	if r.URL.Path == "/group-invite" {
		chat := r.URL.Query().Get("chat_id")
		if chat == "" {
			chat = r.URL.Query().Get("chat")
		}
		return chat, nil
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return "", fmt.Errorf("read body: %w", err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	var fields struct {
		ChatID     string `json:"chat_id"`
		Platform   string `json:"platform"`
		Identifier string `json:"identifier"`
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &fields); err != nil {
			return "", fmt.Errorf("invalid JSON body")
		}
	}
	if r.URL.Path == "/start_chat" {
		if fields.Platform == "" || fields.Identifier == "" {
			return "", nil
		}
		return fields.Platform + ":" + fields.Identifier, nil
	}
	return fields.ChatID, nil
}
