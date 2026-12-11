package lark

import (
	"encoding/json"
	"strings"
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func strp(s string) *string { return &s }

const testBot = "ou_bot"

func received(chatType, senderType, content string, mentions ...*larkim.MentionEvent) *larkim.P2MessageReceiveV1 {
	return &larkim.P2MessageReceiveV1{Event: &larkim.P2MessageReceiveV1Data{
		Sender: &larkim.EventSender{SenderType: strp(senderType), SenderId: &larkim.UserId{OpenId: strp("ou_person")}},
		Message: &larkim.EventMessage{
			MessageId: strp("om_1"), ChatId: strp("oc_1"), ChatType: strp(chatType), MessageType: strp("text"),
			Content: strp(content), CreateTime: strp("1765443600000"), RootId: strp("om_root"), ThreadId: strp("omt_1"),
			Mentions: mentions,
		},
	}}
}

func mention(key, openID, name string) *larkim.MentionEvent {
	return &larkim.MentionEvent{Key: strp(key), Id: &larkim.UserId{OpenId: strp(openID)}, Name: strp(name)}
}

func TestBotInboxItemTakesDirectMessagesAndGroupMentionsOnly(t *testing.T) {
	text := func(s string) string { b, _ := json.Marshal(map[string]string{"text": s}); return string(b) }
	cases := []struct {
		name string
		ev   *larkim.P2MessageReceiveV1
		bot  string
		ok   bool
		text string
	}{
		{"direct message", received("p2p", "user", text("hello there")), testBot, true, "hello there"},
		{"direct message without the bot's id", received("p2p", "user", text("hi")), "", true, "hi"},
		{"group mention", received("group", "user", text("@_user_1 please check @_user_2"),
			mention("@_user_1", testBot, "Assistant"), mention("@_user_2", "ou_ann", "Ann")), testBot, true, "please check @Ann"},
		{"topic group mention", received("topic_group", "user", text("@_user_1 go"), mention("@_user_1", testBot, "Assistant")), testBot, true, "go"},
		{"group without mention", received("group", "user", text("@_user_1 hi"), mention("@_user_1", "ou_ann", "Ann")), testBot, false, ""},
		{"group @all", received("group", "user", text("@_all standup now"), &larkim.MentionEvent{Key: strp("@_all"), Id: &larkim.UserId{OpenId: strp(""), UserId: strp("all")}, Name: strp("All")}), testBot, false, ""},
		{"group when the bot is unknown", received("group", "user", text("@_user_1 hi"), mention("@_user_1", testBot, "Assistant")), "", false, ""},
		{"another app", received("p2p", "app", text("hi")), testBot, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			item, ok := botInboxItem(tc.ev, tc.bot, "Assistant")
			if ok != tc.ok {
				t.Fatalf("ok=%v want %v", ok, tc.ok)
			}
			if !ok {
				return
			}
			if item.Text != tc.text {
				t.Fatalf("text=%q want %q", item.Text, tc.text)
			}
			if item.ID != "lark:om_1" || item.ChatID != "lark:oc_1" || item.SenderID != "ou_person" ||
				item.RootID != "lark:om_root" || item.ThreadID != "omt_1" || item.TS != "2025-12-11T09:00:00Z" {
				t.Fatalf("item=%+v", item)
			}
		})
	}
}

func TestReadableTextFromAPost(t *testing.T) {
	got := readableText("@@_user_1 look at this\n  with   @Ann", []*larkim.MentionEvent{mention("@_user_1", testBot, "")}, testBot, "")
	if got != "look at this\nwith @Ann" {
		t.Fatalf("got %q", got)
	}
}

func TestParseBotInfo(t *testing.T) {
	id, err := parseBotInfo([]byte(`{"code":0,"msg":"ok","bot":{"open_id":"ou_bot","app_name":"Assistant"}}`))
	if err != nil || id.ID != "ou_bot" || id.Name != "Assistant" {
		t.Fatalf("id=%+v err=%v", id, err)
	}
	if _, err := parseBotInfo([]byte(`{"code":99991663,"msg":"bad token"}`)); err == nil {
		t.Fatal("an error code must fail")
	}
}

func TestPostContentAndDedupeKey(t *testing.T) {
	var p map[string]map[string][][]map[string]string
	if err := json.Unmarshal([]byte(postContent("**hi**\n- a")), &p); err != nil {
		t.Fatal(err)
	}
	if el := p["en_us"]["content"][0][0]; el["tag"] != "md" || el["text"] != "**hi**\n- a" {
		t.Fatalf("post=%v", p)
	}
	if dedupeKey("", "md") != "" {
		t.Fatal("no key, no uuid")
	}
	a, b := dedupeKey("req:1:0", "md"), dedupeKey("req:1:0", "text")
	if len(a) > 50 || a == b || a != dedupeKey("req:1:0", "md") || strings.ContainsAny(a, " :") {
		t.Fatalf("keys %q %q", a, b)
	}
}

func TestCardContent(t *testing.T) {
	var card struct {
		Config   map[string]bool     `json:"config"`
		Elements []map[string]string `json:"elements"`
	}
	if err := json.Unmarshal([]byte(cardContent("**Task 7**\n- [x] plan")), &card); err != nil {
		t.Fatal(err)
	}
	if !card.Config["update_multi"] || len(card.Elements) != 1 || card.Elements[0]["tag"] != "markdown" || card.Elements[0]["content"] != "**Task 7**\n- [x] plan" {
		t.Fatalf("card=%+v", card)
	}
}
