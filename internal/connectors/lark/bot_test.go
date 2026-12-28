package lark

import (
	"encoding/json"
	"strings"
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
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
		name   string
		ev     *larkim.P2MessageReceiveV1
		bot    string
		ok     bool
		text   string
		reason string
	}{
		{"direct message", received("p2p", "user", text("hello there")), testBot, true, "hello there", "dm"},
		{"direct message without the bot's id", received("p2p", "user", text("hi")), "", true, "hi", "dm"},
		{"group mention", received("group", "user", text("@_user_1 please check @_user_2"),
			mention("@_user_1", testBot, "Assistant"), mention("@_user_2", "ou_ann", "Ann")), testBot, true, "please check @Ann", "mention"},
		{"topic group mention", received("topic_group", "user", text("@_user_1 go"), mention("@_user_1", testBot, "Assistant")), testBot, true, "go", "mention"},
		{"group without mention", received("group", "user", text("@_user_1 hi"), mention("@_user_1", "ou_ann", "Ann")), testBot, false, "", ""},
		{"group @all", received("group", "user", text("@_all standup now"), &larkim.MentionEvent{Key: strp("@_all"), Id: &larkim.UserId{OpenId: strp(""), UserId: strp("all")}, Name: strp("All")}), testBot, false, "", ""},
		{"group when the bot is unknown", received("group", "user", text("@_user_1 hi"), mention("@_user_1", testBot, "Assistant")), "", false, "", ""},
		{"another app", received("p2p", "app", text("hi")), testBot, false, "", ""},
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
			if item.Reason != tc.reason || item.ReasonID != "" || item.Via != "" {
				t.Fatalf("reason=%q reason_id=%q via=%q want %q", item.Reason, item.ReasonID, item.Via, tc.reason)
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
	if err := json.Unmarshal([]byte(cardContent("", "**Task 7**\n- [x] plan", nil)), &card); err != nil {
		t.Fatal(err)
	}
	if !card.Config["update_multi"] || len(card.Elements) != 1 || card.Elements[0]["tag"] != "markdown" || card.Elements[0]["content"] != "**Task 7**\n- [x] plan" {
		t.Fatalf("card=%+v", card)
	}
}

func TestBotInboxItemTakesGroupRepliesInTheBotsThread(t *testing.T) {
	text := func(s string) string { b, _ := json.Marshal(map[string]string{"text": s}); return string(b) }
	reply := func() *larkim.P2MessageReceiveV1 {
		ev := received("group", "user", text("and the second one?"))
		ev.Event.Message.ParentId = strp("om_bot_answer")
		return ev
	}
	var asked []string
	botThread := func(ids []string) (string, bool) {
		asked = ids
		return ids[0], ids[0] == "om_bot_answer"
	}
	item, ok := botInboxItemIn(reply(), testBot, "Assistant", botThread)
	if !ok || item.Text != "and the second one?" || item.ParentID != "lark:om_bot_answer" || item.Via != "thread" ||
		item.Reason != "thread_reply" || item.ReasonID != "lark:om_bot_answer" {
		t.Fatalf("reply in the bot's thread: ok=%v item=%+v", ok, item)
	}
	if len(asked) != 2 || asked[0] != "om_bot_answer" || asked[1] != "om_root" {
		t.Fatalf("asked about %v, want the parent then the root", asked)
	}
	rootOnly := func(ids []string) (string, bool) { return "om_root", true }
	if item, ok := botInboxItemIn(reply(), testBot, "Assistant", rootOnly); !ok || item.Reason != "thread_root" || item.ReasonID != "lark:om_root" {
		t.Fatalf("a reply in a thread the app started: ok=%v item=%+v", ok, item)
	}
	inTopic := received("group", "user", text("posted in the topic"))
	inTopic.Event.Message.ParentId = strp("om_root")
	if item, ok := botInboxItemIn(inTopic, testBot, "Assistant", rootOnly); !ok || item.Reason != "thread_root" {
		t.Fatalf("a reply to the root is a thread_root item: ok=%v item=%+v", ok, item)
	}
	if _, ok := botInboxItemIn(reply(), testBot, "Assistant", func([]string) (string, bool) { return "", false }); ok {
		t.Fatal("a reply in someone else's thread must not reach the bot")
	}
	if _, ok := botInboxItemIn(reply(), "", "Assistant", botThread); ok {
		t.Fatal("without the bot's id no group message reaches it")
	}
	if _, ok := botInboxItem(reply(), testBot, "Assistant"); ok {
		t.Fatal("botInboxItem keeps the mention-only rule")
	}
	if _, ok := botInboxItemIn(reply(), testBot, "Assistant", nil); ok {
		t.Fatal("no thread lookup means mention only")
	}
	plain := received("group", "user", text("hello"))
	plain.Event.Message.RootId = nil
	if _, ok := botInboxItemIn(plain, testBot, "Assistant", func([]string) (string, bool) { t.Fatal("no thread: no lookup"); return "", true }); ok {
		t.Fatal("a plain group message without mention must not reach the bot")
	}
}

func TestMessageAddressesBot(t *testing.T) {
	app := &larkim.Message{Sender: &larkim.Sender{Id: strp("cli_app"), IdType: strp("app_id"), SenderType: strp("app")}}
	other := &larkim.Message{Sender: &larkim.Sender{Id: strp("cli_other"), SenderType: strp("app")}}
	person := &larkim.Message{Sender: &larkim.Sender{Id: strp("ou_person"), SenderType: strp("user")}}
	mentioning := &larkim.Message{Sender: person.Sender, Mentions: []*larkim.Mention{{Id: strp(testBot)}}}
	for name, tc := range map[string]struct {
		msg  *larkim.Message
		want bool
	}{"sent by the bot": {app, true}, "another app": {other, false}, "a person": {person, false},
		"mentions the bot": {mentioning, true}, "nil": {nil, false}} {
		if got := messageAddressesBot(tc.msg, "cli_app", testBot); got != tc.want {
			t.Errorf("%s: got %v want %v", name, got, tc.want)
		}
	}
}

func TestBotInboxItemCountsOtherMentions(t *testing.T) {
	text := func(s string) string { b, _ := json.Marshal(map[string]string{"text": s}); return string(b) }
	alone, ok := botInboxItem(received("group", "user", text("cc @_user_1"), mention("@_user_1", testBot, "Assistant")), testBot, "Assistant")
	if !ok || alone.OtherMentions == nil || *alone.OtherMentions != 0 || alone.Text != "cc" {
		t.Fatalf("alone: ok=%v %+v", ok, alone)
	}
	copied, ok := botInboxItem(received("group", "user", text("@_user_1 @_user_2 status: done"),
		mention("@_user_1", testBot, "Assistant"), mention("@_user_2", "ou_ann", "Ann")), testBot, "Assistant")
	if !ok || copied.OtherMentions == nil || *copied.OtherMentions != 1 {
		t.Fatalf("copied: ok=%v %+v", ok, copied)
	}
}

func TestCardContentWithButtons(t *testing.T) {
	var card struct {
		Elements []struct {
			Tag     string `json:"tag"`
			Content string `json:"content"`
			Actions []struct {
				Tag  string            `json:"tag"`
				Type string            `json:"type"`
				Text map[string]string `json:"text"`
				Val  map[string]string `json:"value"`
			} `json:"actions"`
		} `json:"elements"`
	}
	raw := cardContent("", "📥 request", nil, connectors.BotButton{Text: "Approve", Value: map[string]string{"decision": "approve"}, Style: "primary"},
		connectors.BotButton{Text: "Reject", Value: map[string]string{"decision": "reject"}, Style: "danger"},
		connectors.BotButton{Text: "Odd", Style: "weird"})
	if err := json.Unmarshal([]byte(raw), &card); err != nil {
		t.Fatal(err)
	}
	if len(card.Elements) != 2 || card.Elements[0].Tag != "markdown" || card.Elements[1].Tag != "action" {
		t.Fatalf("elements=%+v", card.Elements)
	}
	acts := card.Elements[1].Actions
	if len(acts) != 3 || acts[0].Tag != "button" || acts[0].Type != "primary" || acts[0].Text["content"] != "Approve" ||
		acts[0].Val["decision"] != "approve" || acts[1].Type != "danger" || acts[2].Type != "default" || acts[2].Val == nil {
		t.Fatalf("actions=%+v", acts)
	}
}

func TestCardContentHeaderAndDividers(t *testing.T) {
	var card struct {
		Header *struct {
			Title map[string]string `json:"title"`
		} `json:"header"`
		Elements []struct{ Tag, Content string } `json:"elements"`
	}
	if err := json.Unmarshal([]byte(cardContent("Ann asks", "one\n\n---\n\ntwo", nil)), &card); err != nil {
		t.Fatal(err)
	}
	if card.Header == nil || card.Header.Title["content"] != "Ann asks" {
		t.Fatalf("header = %+v", card.Header)
	}
	if e := card.Elements; len(e) != 3 || e[0].Content != "one" || e[1].Tag != "hr" || e[2].Content != "two" {
		t.Fatalf("elements = %+v", e)
	}
}

func TestMessageFromApp(t *testing.T) {
	app := &larkim.Message{Sender: &larkim.Sender{Id: strp("cli_app"), SenderType: strp("app")}}
	other := &larkim.Message{Sender: &larkim.Sender{Id: strp("cli_other"), SenderType: strp("app")}}
	person := &larkim.Message{Sender: &larkim.Sender{Id: strp("ou_person"), SenderType: strp("user")}}
	mentioning := &larkim.Message{Sender: person.Sender, Mentions: []*larkim.Mention{{Id: strp(testBot)}}}
	for name, tc := range map[string]struct {
		msg   *larkim.Message
		appID string
		want  bool
	}{"sent by the app": {app, "cli_app", true}, "another app": {other, "cli_app", false},
		"a person who mentions the bot": {mentioning, "cli_app", false}, "no app id": {app, "", false}} {
		if got := messageFromApp(tc.msg, tc.appID); got != tc.want {
			t.Errorf("%s: got %v want %v", name, got, tc.want)
		}
	}
}

func TestBotThreadIsInTheItemJSON(t *testing.T) {
	b, err := json.Marshal(connectors.BotInboxItem{ID: "lark:om_1", BotThread: true})
	if err != nil || !strings.Contains(string(b), `"bot_thread":true`) {
		t.Fatalf("json=%s err=%v", b, err)
	}
	b, _ = json.Marshal(connectors.BotInboxItem{ID: "lark:om_1"})
	if strings.Contains(string(b), "bot_thread") {
		t.Fatalf("absent when false: %s", b)
	}
}

func TestCardInput(t *testing.T) {
	type element struct {
		Tag, Name  string
		ActionType string            `json:"action_type"`
		Default    string            `json:"default_value"`
		Label      map[string]string `json:"label"`
		Value      map[string]string `json:"value"`
		Elements   []element         `json:"elements"`
		Columns    []element         `json:"columns"`
	}
	var card struct {
		Elements []element `json:"elements"`
	}
	raw := cardContent("", "I'd reply", &connectors.BotInput{Label: "Feedback", Value: "shorter"},
		connectors.BotButton{Text: "Send message", Value: map[string]string{"decision": "approve"}, Style: "primary"},
		connectors.BotButton{Text: "Share feedback", Value: map[string]string{"decision": "feedback"}})
	if err := json.Unmarshal([]byte(raw), &card); err != nil {
		t.Fatal(err)
	}
	if len(card.Elements) != 3 || card.Elements[2].Tag != "form" || len(card.Elements[2].Elements) != 2 {
		t.Fatalf("card=%s", raw)
	}
	box, row := card.Elements[2].Elements[0], card.Elements[2].Elements[1]
	if box.Tag != "input" || box.Name != connectors.BotInputKey || box.Default != "shorter" || box.Label["content"] != "Feedback" {
		t.Fatalf("box=%+v", box)
	}
	names := map[string]bool{}
	for _, c := range row.Columns {
		b := c.Elements[0]
		if b.ActionType != "form_submit" || b.Value["decision"] == "" || names[b.Name] {
			t.Fatalf("button=%+v", b)
		}
		names[b.Name] = true
	}
	if len(names) != 2 {
		t.Fatalf("row=%+v", row)
	}
}
