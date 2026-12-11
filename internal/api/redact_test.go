package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRedactText(t *testing.T) {
	cases := []struct{ in, want string }{
		{"Your OTP is 482913. Do not share it.", "Your OTP is [redacted code]. Do not share it."},
		{"123-456 is your verification code", "[redacted code] is your verification code"},
		{"您的验证码是 583920", "您的验证码是 [redacted code]"},
		{"Use code is 7731 to sign in", "Use code is [redacted code] to sign in"},
		{"See you at 1930 near block 1234", "See you at 1930 near block 1234"}, // no code context
		{"My IC is S1234567D", "My IC is [redacted id]"},
		{"card 4111 1111 1111 1111 exp 12/29", "card [redacted card] exp 12/29"},
		{"card 4111111111111111", "card [redacted card]"},
		{"not a card 4111111111111112", "not a card 4111111111111112"}, // fails Luhn
		{"telegram:-1004111111111111", "telegram:-1004111111111111"},   // an id, not a card
		{"4111111111111111@s.whatsapp.net", "4111111111111111@s.whatsapp.net"},
	}
	for _, c := range cases {
		if got := RedactText(c.in); got != c.want {
			t.Errorf("RedactText(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestRedactJSONKeepsJSONValid(t *testing.T) {
	in := []byte(`{"chat_id":"whatsapp:6580001111@s.whatsapp.net","text":"line one\n482913 is your OTP <b>","n":482913}` + "\n")
	out := RedactJSON(in)
	var v map[string]any
	if err := json.Unmarshal(out, &v); err != nil {
		t.Fatalf("invalid JSON after redaction: %v\n%s", err, out)
	}
	if v["text"] != "line one\n[redacted code] is your OTP <b>" {
		t.Errorf("text = %q", v["text"])
	}
	if v["chat_id"] != "whatsapp:6580001111@s.whatsapp.net" || v["n"] != float64(482913) {
		t.Errorf("ids or numbers changed: %v", v)
	}
}

func TestReadCredentialIsRedactedAdminIsNot(t *testing.T) {
	body := `{"text":"Your OTP is 482913"}`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body[:10])) // split across writes on purpose
		_, _ = w.Write([]byte(body[10:]))
	})
	get := func(p Policy, token string) string {
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "http://127.0.0.1:8717/read?chat_id=x", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		SecureHandler(h, p).ServeHTTP(rec, r)
		return rec.Body.String()
	}
	p := Policy{AdminToken: "admin", ReadToken: "reader"}
	if got := get(p, "reader"); strings.Contains(got, "482913") || !strings.Contains(got, redactedCode) {
		t.Errorf("reader saw %s", got)
	}
	if got := get(p, "admin"); got != body {
		t.Errorf("admin saw %s", got)
	}
	sub := "subscriber-credential"
	sum := sha256.Sum256([]byte(sub))
	p.Subscribers = []Subscriber{{Name: "agent", TokenSHA256: hex.EncodeToString(sum[:])}}
	if got := get(p, sub); strings.Contains(got, "482913") || !strings.Contains(got, redactedCode) {
		t.Errorf("subscriber saw %s", got)
	}
	p.ShowSensitiveToReaders = true
	if got := get(p, "reader"); got != body {
		t.Errorf("unredacted reader saw %s", got)
	}
}
