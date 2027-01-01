package lark

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	lark "github.com/larksuite/oapi-sdk-go/v3"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

func TestTagMembers(t *testing.T) {
	members := []chatMember{
		{"ou_ann", "Ann Lee"}, {"ou_tan", "Ann Lee Tan"}, {"ou_bo", "Bo"}, {"ou_wei", "陈伟"},
		{"ou_sam1", "Sam Ong"}, {"ou_sam2", "Sam Ong"},
	}
	ann, tan := `<at user_id="ou_ann">Ann Lee</at>`, `<at user_id="ou_tan">Ann Lee Tan</at>`
	for in, want := range map[string]string{
		"@Ann Lee I couldn't":              ann + " I couldn't",
		"hi @ann lee, and @Ann Lee Tan.":   "hi " + ann + ", and " + tan + ".",
		"@[Ann Lee] and @{Ann  Lee Tan}!":  ann + " and " + tan + "!",
		"(@Ann Lee's doc)":                 "(" + ann + "'s doc)",
		"请@陈伟看一下":                          `请<at user_id="ou_wei">陈伟</at>看一下`,
		"@Ann can you":                     "@Ann can you",
		"@Bob and @Nobody Here":            "@Bob and @Nobody Here",
		"@Sam Ong":                         "@Sam Ong",
		"bo@Bo mail a@bo.example":          "bo@Bo mail a@bo.example",
		"`@Ann Lee` ```\n@Ann Lee\n```":    "`@Ann Lee` ```\n@Ann Lee\n```",
		`<at user_id="ou_x">@Ann Lee</at>`: `<at user_id="ou_x">@Ann Lee</at>`,
		"https://x.example/@Ann Lee":       "https://x.example/@Ann Lee",
		"@Ann Lee\n@Bo":                    ann + "\n" + `<at user_id="ou_bo">Bo</at>`,
		"@[Ann Lee":                        "@[Ann Lee",
		"trailing @":                       "trailing @",
	} {
		if got := tagMembers(in, members); got != want {
			t.Errorf("%q\n got %q\nwant %q", in, got, want)
		}
	}
	if got := tagMembers("@A<b", []chatMember{{"ou_1", "A<b"}}); got != `<at user_id="ou_1">A&lt;b</at>` {
		t.Errorf("markup in a name: %q", got)
	}
}

func TestBotSendMentionsGroupMembers(t *testing.T) {
	var sent []string
	lists, fail := 0, false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "tenant_access_token"):
			_, _ = io.WriteString(w, `{"code":0,"tenant_access_token":"t","expire":7200}`)
		case strings.HasSuffix(r.URL.Path, "/members"):
			lists++
			if fail {
				_, _ = io.WriteString(w, `{"code":232011,"msg":"not in the chat"}`)
			} else if r.URL.Query().Get("page_token") == "" {
				_, _ = io.WriteString(w, `{"code":0,"data":{"has_more":true,"page_token":"p2","items":[{"member_id":"ou_bo","name":"Bo"}]}}`)
			} else {
				_, _ = io.WriteString(w, `{"code":0,"data":{"has_more":false,"items":[{"member_id":"ou_ann","name":"Ann Lee"}]}}`)
			}
		default:
			var body struct {
				Content string `json:"content"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			sent = append(sent, body.Content)
			_, _ = io.WriteString(w, `{"code":0,"data":{"message_id":"om_new"}}`)
		}
	}))
	defer srv.Close()
	c := &Connector{client: lark.NewClient("cli_app", "secret", lark.WithOpenBaseUrl(srv.URL)), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	send := func(req connectors.BotSendRequest) string {
		t.Helper()
		if _, err := c.BotSend(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		return sent[len(sent)-1]
	}
	// JSON escapes < and > in the request.
	tag := `\u003cat user_id=\"ou_ann\"\u003eAnn Lee\u003c/at\u003e`
	if got := send(connectors.BotSendRequest{ChatID: "lark:oc_1", ReplyTo: "lark:om_1", InThread: true, Text: "@Ann Lee done"}); !strings.Contains(got, tag+" done") {
		t.Fatalf("reply: %s", got)
	}
	if got := send(connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "@Ann Lee again", Plain: true}); !strings.Contains(got, tag) || lists != 2 {
		t.Fatalf("plain: %s, %d lists", got, lists)
	}
	if got := send(connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "@Ann Lee", Card: true}); strings.Contains(got, "user_id") {
		t.Fatalf("a card must not notify: %s", got)
	}
	send(connectors.BotSendRequest{ChatID: "lark:oc_2", Text: "nobody named"})
	if lists != 2 {
		t.Fatalf("members read for a text without @: %d", lists)
	}
	fail = true
	if got := send(connectors.BotSendRequest{ChatID: "lark:oc_3", Text: "@Ann Lee done"}); !strings.Contains(got, "@Ann Lee done") {
		t.Fatalf("unreadable members must not stop the send: %s", got)
	}
}
