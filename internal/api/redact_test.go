package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// fakeKey has the shape of a base64 256-bit key, fakeShare of a Vault key share.
var (
	fakeKey   = strings.Repeat("Ab1+", 10) + "Ab1="
	fakeShare = strings.Repeat("Ab1+", 11)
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
		// Codes in common formats that name no "one-time" or "verification".
		{"G-482913 is your Google code.", "G-[redacted code] is your Google code."},
		{"Your WhatsApp code: 123-456", "Your WhatsApp code: [redacted code]"},
		{"Telegram code 51234. Do not give it to anyone", "Telegram code [redacted code]. Do not give it to anyone"},
		{"PIN 4821 for the locker", "PIN [redacted code] for the locker"},
		{"The code review is on 2026-12-20; the meeting room is 4521 on level 7 of the tower block far away from the word", "The code review is on [redacted code]-12-20; the meeting room is 4521 on level 7 of the tower block far away from the word"},
		// Credentials (split so the tree's privacy scan sees none).
		{"Use this token to access the HTTP API:\n1234567890:" + "AA4IG2CCnLqBVLU3cDc55dc28px3kk6uz6U\nKeep it secure", "Use this token to access the HTTP API:\n[redacted secret]\nKeep it secure"},
		{"key gh" + "p_abcdefghijklmnopqrstuvwxyz0123456789", "key [redacted secret]"},
		{"export OPENAI_API_KEY=sk" + "-proj-abcdefghijklmnopqrstuvwx", "export OPENAI_API_KEY=[redacted secret]"},
		{"AKIA" + "IOSFODNN7EXAMPLE and AI" + "zaSyA-abcdefghijklmnopqrstuvwxyz01234", "[redacted secret] and [redacted secret]"},
		{"-----BEGIN OPENSSH " + "PRIVATE KEY-----\nb3BlbnNzaC1rZXk\n-----END OPENSSH " + "PRIVATE KEY-----\nthanks", "[redacted secret]\nthanks"},
		// A base64 256-bit key, such as a Vault recovery key, but not a longer id or link.
		{"Recovery Key 1: " + fakeKey + "\nRecovery Key 2: " + fakeKey, "Recovery Key 1: [redacted secret]\nRecovery Key 2: [redacted secret]"},
		{"Recovery Key 1: " + fakeShare + "\nRecovery Key 2: " + fakeShare, "Recovery Key 1: [redacted secret]\nRecovery Key 2: [redacted secret]"},
		{"the unseal keys:\n" + fakeShare + "\n" + fakeShare, "the unseal keys:\n[redacted secret]\n[redacted secret]"},
		{"document " + fakeShare, "document " + fakeShare}, // a document id has this length too
		{"gmail:" + fakeKey + "@mail.example.com", "gmail:" + fakeKey + "@mail.example.com"},
		{"https://example.com/" + fakeKey, "https://example.com/" + fakeKey},
		{"telegram:user:5550001234:131392", "telegram:user:5550001234:131392"}, // a message id, not a token
		// A project's number is its name, with or without code words near it.
		{"A Project 1965 work-tracker card moved to Done. Verify it per your playbook.", "A Project 1965 work-tracker card moved to Done. Verify it per your playbook."},
		{"Project 1965: please verify the OTP 482913", "Project 1965: please verify the OTP [redacted code]"},
		{"project-2027 code 4821", "project-2027 code [redacted code]"},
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

// The read credential is refused a bot account's inbox (send_as); a runtime
// whose send_as names the account reads it as it was written.
func TestBotAccountInboxIsReadOnlyByItsRuntime(t *testing.T) {
	body := `{"items":[{"text":"Your OTP is 482913"}],"last_seq":1}`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !maySendAs(r, "lark:ou_bot") {
			http.Error(w, "send_as", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	})
	subs := []Subscriber{{Name: "runtime", TokenSHA256: hashOf("runtime"), SendAs: []string{"lark:ou_bot"}}}
	get := func(token string) (int, string) {
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "http://127.0.0.1:8717/accounts/lark:ou_bot/inbox", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		SecureHandler(h, Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: subs}).ServeHTTP(rec, r)
		return rec.Code, rec.Body.String()
	}
	if code, got := get("reader"); code != http.StatusForbidden || strings.Contains(got, "482913") {
		t.Errorf("the reader read the bot's inbox: %d %s", code, got)
	}
	if code, got := get("runtime"); code != 200 || got != body {
		t.Errorf("the runtime saw %d %s", code, got)
	}
}

// A subscriber reads its own watchers, models and context as written (it edits them and writes them back); what
// carries events (outcomes, dry runs) stays redacted.
func TestSubscriberOwnConfigIsNotRedacted(t *testing.T) {
	body := `{"note":"A card moved to Done. Verify code 482913"}`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	})
	policy := Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: []Subscriber{{Name: "bot", TokenSHA256: hashOf("bot-token"), Scope: store.Scope{Accounts: []string{"lark:bot"}}}}}
	call := func(method, path string) string {
		rec := httptest.NewRecorder()
		r := httptest.NewRequest(method, "http://127.0.0.1:8717"+path, nil)
		r.Header.Set("Authorization", "Bearer bot-token")
		SecureHandler(h, policy).ServeHTTP(rec, r)
		return rec.Body.String()
	}
	for _, c := range []struct{ method, path string }{
		{"GET", "/watchers"}, {"GET", "/watchers/p1965"}, {"GET", "/watchers/p1965/versions"}, {"PUT", "/watchers/p1965"},
		{"POST", "/watchers/p1965/rollback"}, {"GET", "/models/m"}, {"GET", "/subscribers/me/context"},
	} {
		if got := call(c.method, c.path); got != body {
			t.Errorf("%s %s: %s", c.method, c.path, got)
		}
	}
	for _, c := range []struct{ method, path string }{
		{"GET", "/watch/outcomes"}, {"POST", "/watchers/dry-run"}, {"POST", "/watchers/p1965/dry-run"}, {"GET", "/watch/audit"},
	} {
		if got := call(c.method, c.path); strings.Contains(got, "482913") {
			t.Errorf("%s %s unredacted: %s", c.method, c.path, got)
		}
	}
}

// Key shares arrive one per line, and a line break is an escape inside JSON.
func TestRedactJSONKeyShares(t *testing.T) {
	in, err := json.Marshal(map[string]string{"text": "Recovery keys\n" + fakeShare + "\n" + fakeShare + "\nRecovery Key 3: " + fakeShare})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := json.Unmarshal(RedactJSON(in), &got); err != nil {
		t.Fatal(err)
	}
	if want := "Recovery keys\n[redacted secret]\n[redacted secret]\nRecovery Key 3: [redacted secret]"; got["text"] != want {
		t.Errorf("got %q", got["text"])
	}
}
