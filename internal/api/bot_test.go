package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// fakeAccountBot records what a bot account's endpoints hand the daemon.
type fakeAccountBot struct {
	fakeBackend
	account, edited, decided string
	docURL, docChat          string
	sent                     connectors.BotSendRequest
	file                     connectors.BotFileRequest
	after                    int64
	err                      error
}

func (f *fakeAccountBot) SendAs(_ context.Context, account string, req connectors.BotSendRequest) (connectors.BotSent, error) {
	f.account, f.sent = account, req
	return connectors.BotSent{SentID: "lark:om_sent", Format: "markdown"}, f.err
}
func (f *fakeAccountBot) EditAs(_ context.Context, _ string, req connectors.BotEditRequest) error {
	msgID, text := req.MessageID, req.Text
	f.edited = msgID + "=" + text
	return f.err
}
func (f *fakeAccountBot) ReactAs(context.Context, string, string, string, string) error { return f.err }
func (f *fakeAccountBot) SendFileAs(_ context.Context, _ string, req connectors.BotFileRequest) (connectors.BotSent, error) {
	f.file = req
	return connectors.BotSent{SentID: "lark:om_file", Format: "file"}, f.err
}
func (f *fakeAccountBot) InboxAs(_ context.Context, _ string, after int64, _ int) (BotInboxResult, error) {
	f.after = after
	if f.err != nil {
		return BotInboxResult{}, f.err
	}
	return BotInboxResult{Items: []store.BotInboxEntry{{Seq: 7, Item: json.RawMessage(`{"id":"lark:om_1"}`)}}, LastSeq: 7}, nil
}
func (f *fakeAccountBot) IdentityAs(context.Context, string) (connectors.BotIdentity, error) {
	return connectors.BotIdentity{ID: "ou_bot", Name: "Assistant"}, f.err
}
func (f *fakeAccountBot) DecideAs(_ context.Context, _, msgID, decision string, _ BotDecisionProof) (time.Time, error) {
	f.decided = msgID + "=" + decision
	if f.err != nil {
		return time.Time{}, f.err
	}
	if decision == store.BotRequestApproved {
		return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), nil
	}
	return time.Time{}, nil
}
func (f *fakeAccountBot) TaskAs(context.Context, string, connectors.BotTaskRequest) (connectors.BotTaskResult, error) {
	return connectors.BotTaskResult{}, f.err
}
func (f *fakeAccountBot) DocAs(_ context.Context, _ string, url, chat string) (BotDocResult, error) {
	f.docURL, f.docChat = url, chat
	return BotDocResult{Title: "Chaos Monkey Dry Run (18 Dec)", Text: "ssh <you>@203.0.113.10"}, f.err
}

const acct = "/accounts/lark:ou_bot"

func TestAccountBotEndpoints(t *testing.T) {
	be := &fakeAccountBot{}
	srv := NewServer(be, NewHub()).Handler()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	w := call("GET", acct+"/inbox?after=5", "")
	var inbox BotInboxResult
	if err := json.Unmarshal(w.Body.Bytes(), &inbox); err != nil || w.Code != 200 || inbox.LastSeq != 7 || be.after != 5 {
		t.Fatalf("inbox: %d %s", w.Code, w.Body.String())
	}
	if w := call("GET", acct+"/inbox", ""); w.Code != 200 || be.after != -1 {
		t.Fatalf("inbox without a cursor starts at the head: %d after=%d", w.Code, be.after)
	}
	if w := call("GET", acct+"/inbox?after=x", ""); w.Code != 400 {
		t.Fatalf("bad cursor: %d", w.Code)
	}
	w = call("POST", acct+"/send", `{"chat_id":"lark:oc_1","text":"hi","reply_to":"lark:om_1","in_thread":true,"key":"k","ack_for":"lark:om_1"}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "lark:om_sent") || be.account != "lark:ou_bot" ||
		be.sent.ReplyTo != "lark:om_1" || !be.sent.InThread || be.sent.Key != "k" || be.sent.AckFor != "lark:om_1" {
		t.Fatalf("send: %d %s %+v", w.Code, w.Body.String(), be.sent)
	}
	for _, bad := range []string{`{"text":"hi"}`, `{"chat_id":"lark:oc_1"}`, `{"chat_id":"lark:oc_1","text":"hi","in_thread":true}`, `nope`,
		`{"chat_id":"lark:oc_1","text":"` + strings.Repeat("a", maxBotText+1) + `"}`} {
		if w := call("POST", acct+"/send", bad); w.Code != 400 {
			t.Fatalf("%.60s: %d", bad, w.Code)
		}
	}
	if w := call("POST", acct+"/send", `{"chat_id":"lark:oc_1","text":"- [ ] step","card":true}`); w.Code != 200 || !be.sent.Card {
		t.Fatalf("card send: %d", w.Code)
	}
	if w := call("POST", acct+"/edit", `{"message_id":"lark:om_sent","text":"- [x] step"}`); w.Code != 200 || be.edited != "lark:om_sent=- [x] step" {
		t.Fatalf("edit: %d %q", w.Code, be.edited)
	}
	if w := call("POST", acct+"/edit", `{"message_id":"lark:om_sent"}`); w.Code != 400 {
		t.Fatalf("edit without text: %d", w.Code)
	}
	if w := call("POST", acct+"/react", `{"message_id":"lark:om_1","emoji":"Get"}`); w.Code != 200 {
		t.Fatalf("react: %d", w.Code)
	}
	if w := call("GET", acct+"/identity", ""); w.Code != 200 || !strings.Contains(w.Body.String(), "ou_bot") {
		t.Fatalf("identity: %d", w.Code)
	}
	docLink := url.QueryEscape("https://glints.sg.larksuite.com/docx/F3qjddhbaoA0m6xmc77laMZOgwf")
	if w := call("GET", acct+"/doc?url="+docLink+"&chat="+url.QueryEscape("lark:oc_1"), ""); w.Code != 200 ||
		!strings.Contains(w.Body.String(), "203.0.113.10") || be.docURL == "" || be.docChat != "lark:oc_1" {
		t.Fatalf("doc: %d %s %+v", w.Code, w.Body.String(), be)
	}
	if w := call("GET", acct+"/doc?url="+docLink, ""); w.Code != 400 {
		t.Fatalf("doc without a chat: %d", w.Code)
	}
	be.err = connectors.ErrNoBot
	if w := call("GET", acct+"/inbox", ""); w.Code != 400 {
		t.Fatalf("no bot: %d", w.Code)
	}
	be.err = errors.New("lark down")
	if w := call("POST", acct+"/send", `{"chat_id":"lark:oc_1","text":"hi"}`); w.Code != 502 {
		t.Fatalf("platform failure: %d", w.Code)
	}
}

func multipartFile(t *testing.T, fields map[string]string, name string, data []byte) (*bytes.Buffer, string) {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	if name != "" {
		part, err := mw.CreateFormFile("file", name)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = part.Write(data)
	}
	_ = mw.Close()
	return &body, mw.FormDataContentType()
}

func TestAccountFileEndpoint(t *testing.T) {
	be := &fakeAccountBot{}
	subs := []Subscriber{{Name: "runtime", TokenSHA256: hashOf("runtime"), SendAs: []string{"lark:ou_bot"}}}
	// Through the security layer, as the runtime and as the administrator: a file past the 1 MiB JSON cap still goes.
	h := SecureHandler(NewServer(be, NewHub()).Handler(), Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: subs})
	big := bytes.Repeat([]byte("x"), 3<<20)
	for _, token := range []string{"runtime", "admin"} {
		be.file = connectors.BotFileRequest{}
		body, ctype := multipartFile(t, map[string]string{"chat_id": "lark:oc_1", "reply_to": "lark:om_1", "in_thread": "true", "key": "k"}, "../report.pdf", big)
		r := httptest.NewRequest("POST", "http://127.0.0.1:8717"+acct+"/file", body)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", ctype)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || !strings.Contains(w.Body.String(), "lark:om_file") {
			t.Fatalf("file as %s: %d %s", token, w.Code, w.Body.String())
		}
		if be.file.Name != "report.pdf" || len(be.file.Data) != len(big) || be.file.ReplyTo != "lark:om_1" || !be.file.InThread || be.file.Key != "k" || be.file.ChatID != "lark:oc_1" {
			t.Fatalf("request as %s: %+v", token, be.file.Name)
		}
	}
	srv := NewServer(be, NewHub()).Handler()
	post := func(fields map[string]string, name string, data []byte) int {
		body, ctype := multipartFile(t, fields, name, data)
		r := httptest.NewRequest("POST", acct+"/file", body)
		r.Header.Set("Content-Type", ctype)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w.Code
	}
	if c := post(map[string]string{}, "a.txt", []byte("x")); c != 400 {
		t.Fatalf("no chat: %d", c)
	}
	if c := post(map[string]string{"chat_id": "lark:oc_1"}, "", nil); c != 400 {
		t.Fatalf("no file: %d", c)
	}
	if c := post(map[string]string{"chat_id": "lark:oc_1"}, "a.txt", nil); c != 400 {
		t.Fatalf("empty file: %d", c)
	}
	if c := post(map[string]string{"chat_id": "lark:oc_1", "in_thread": "1"}, "a.txt", []byte("x")); c != 400 {
		t.Fatalf("in_thread without reply_to: %d", c)
	}
	if c := post(map[string]string{"chat_id": "lark:oc_1"}, "a.txt", bytes.Repeat([]byte("x"), MaxBotFile+1)); c != 400 {
		t.Fatalf("too big: %d", c)
	}
}

func TestBotStatusRefusesWhatTheAllowListForbids(t *testing.T) {
	if got := botStatus(fmt.Errorf("%w: chat x", connectors.ErrBotNotAllowed)); got != http.StatusForbidden {
		t.Fatalf("status = %d", got)
	}
}

func TestAccountRequestEndpoint(t *testing.T) {
	be := &fakeAccountBot{}
	srv := NewServer(be, NewHub()).Handler()
	call := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest("POST", acct+"/request", strings.NewReader(body)))
		return w
	}
	if w := call(`{"message_id":"lark:om_1","decision":"approve"}`); w.Code != 200 || be.decided != "lark:om_1=approved" || !strings.Contains(w.Body.String(), "2030-01-01") {
		t.Fatalf("approve: %d %s %q", w.Code, w.Body.String(), be.decided)
	}
	if w := call(`{"message_id":"lark:om_2","decision":"reject"}`); w.Code != 200 || be.decided != "lark:om_2=rejected" || strings.Contains(w.Body.String(), "open_until") {
		t.Fatalf("reject: %d %s", w.Code, w.Body.String())
	}
	for _, bad := range []string{`{"message_id":"lark:om_1"}`, `{"decision":"approve"}`, `{"message_id":"lark:om_1","decision":"maybe"}`} {
		if w := call(bad); w.Code != 400 {
			t.Fatalf("%s: %d", bad, w.Code)
		}
	}
	be.err = connectors.ErrBotNotAllowed
	if w := call(`{"message_id":"lark:om_1","decision":"approve"}`); w.Code != 403 {
		t.Fatalf("refused: %d", w.Code)
	}
	be.err = connectors.ErrBotRateLimited
	if w := call(`{"message_id":"lark:om_1","decision":"approve"}`); w.Code != 429 {
		t.Fatalf("rate limited: %d", w.Code)
	}
}

// The /bot/* endpoints were retired: nobody reaches them, the administrator
// included, and "bot" names no credential.
func TestRetiredBotEndpointsAreGone(t *testing.T) {
	h := SecureHandler(NewServer(&fakeAccountBot{}, NewHub()).Handler(), Policy{AdminToken: "admin", ReadToken: "reader"})
	for _, c := range []struct{ method, path, token string }{
		{"GET", "/bot/inbox?platform=lark", "admin"},
		{"GET", "/bot/identity?platform=lark", "admin"},
		{"POST", "/bot/send", "admin"},
		{"POST", "/bot/file", "admin"},
		{"POST", "/bot/request", "admin"},
		{"POST", "/bot/task", "admin"},
		{"GET", "/bot/inbox?platform=lark", "reader"},
	} {
		r := httptest.NewRequest(c.method, "http://127.0.0.1:8717"+c.path, strings.NewReader(`{"chat_id":"lark:oc_1","text":"hi"}`))
		r.Header.Set("Authorization", "Bearer "+c.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusNotFound && w.Code != http.StatusMethodNotAllowed && w.Code != http.StatusForbidden {
			t.Errorf("%s %s as %s: %d", c.method, c.path, c.token, w.Code)
		}
		if c.token == "admin" && w.Code != http.StatusNotFound && w.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s as the administrator: %d, want 404 or 405", c.method, c.path, w.Code)
		}
	}
	r := httptest.NewRequest("GET", "http://127.0.0.1:8717/bot/inbox?platform=lark", nil)
	r.Header.Set("Authorization", "Bearer bot")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("the old bot credential: %d", w.Code)
	}
}
