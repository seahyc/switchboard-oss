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
)

// Policy separates archive readers from administration and outbound actions.
type Policy struct {
	AdminToken    string
	ReadToken     string
	AllowOutbound bool
	// Outbound limits who can be written to and how often, once AllowOutbound is
	// set. Nil applies no recipient list and no rate cap.
	Outbound *OutboundGuard
}

// Capabilities is what GET /capabilities reports for the presented credential.
// Clients use it to decide which actions to offer: the MCP adapter lists its
// send tools only when Role is "admin" and Outbound is true.
type Capabilities struct {
	Role     string `json:"role"`     // "read" or "admin"
	Outbound bool   `json:"outbound"` // the daemon accepts outbound actions from this credential
}

const (
	RoleRead  = "read"
	RoleAdmin = "admin"
)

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
		if r.Header.Get("Origin") != "" {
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
		reader := admin || tokenEqual(credential, policy.ReadToken)
		if !reader || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "API credential required", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/capabilities" {
			caps := Capabilities{Role: RoleRead}
			if admin {
				caps = Capabilities{Role: RoleAdmin, Outbound: policy.AllowOutbound}
			}
			writeJSON(w, caps)
			return
		}
		outbound := outboundPath(r)
		readOnly := r.Method == http.MethodGet && r.URL.Path != "/auth/status"
		if r.Method == http.MethodPost && r.URL.Path == "/query-sql" {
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
		next.ServeHTTP(w, r)
	})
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
