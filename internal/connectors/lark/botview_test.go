package lark

import (
	"encoding/json"
	"testing"

	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestArchivedReceiveEventBothShapes(t *testing.T) {
	live := `{"sender":{"sender_id":{"open_id":"ou_ann"},"sender_type":"user"},
	  "message":{"message_id":"om_1","chat_id":"oc_g","chat_type":"group","message_type":"text",
	  "content":"{\"text\":\"@_user_1 hello\"}","create_time":"1796977743171",
	  "mentions":[{"key":"@_user_1","id":{"open_id":"ou_bot"},"name":"Assistant"}]}}`
	listed := `{"message_id":"om_2","chat_id":"oc_g","msg_type":"text","create_time":"1796977743171",
	  "sender":{"id":"ou_ann","id_type":"open_id","sender_type":"user"},
	  "body":{"content":"{\"text\":\"@_user_1 hello\"}"},
	  "mentions":[{"key":"@_user_1","id":"ou_bot","id_type":"open_id","name":"Assistant"}]}`
	plain := `{"message_id":"om_3","chat_id":"oc_g","msg_type":"text","create_time":"1796977743171",
	  "sender":{"id":"ou_ann","id_type":"open_id","sender_type":"user"},"body":{"content":"{\"text\":\"chatter\"}"}}`
	for name, raw := range map[string]string{"live": live, "listed": listed} {
		ev, ok := archivedReceiveEvent(event.Message{Platform: event.PlatformLark, ChatType: event.ChatGroup, Raw: json.RawMessage(raw)})
		if !ok {
			t.Fatalf("%s: not parsed", name)
		}
		item, ok := botInboxItemIn(ev, "ou_bot", "Assistant", nil)
		if !ok || item.SenderID != "ou_ann" || item.Text != "hello" || item.ChatType != event.ChatGroup || item.ChatID != "lark:oc_g" {
			t.Fatalf("%s: item %+v ok=%v", name, item, ok)
		}
	}
	ev, ok := archivedReceiveEvent(event.Message{Platform: event.PlatformLark, ChatType: event.ChatGroup, Raw: json.RawMessage(plain)})
	if !ok {
		t.Fatal("plain: not parsed")
	}
	if _, ok := botInboxItemIn(ev, "ou_bot", "Assistant", nil); ok {
		t.Fatal("a group message that does not mention the bot addressed it")
	}
	dm, _ := archivedReceiveEvent(event.Message{Platform: event.PlatformLark, ChatType: event.ChatDM, Raw: json.RawMessage(plain)})
	if item, ok := botInboxItemIn(dm, "ou_bot", "Assistant", nil); !ok || item.ChatType != event.ChatDM {
		t.Fatalf("direct message: %+v %v", item, ok)
	}
	// The bot's own sends carry no raw payload: never an inbox item.
	if _, ok := archivedReceiveEvent(event.Message{Platform: event.PlatformLark}); ok {
		t.Fatal("empty raw parsed")
	}
}

func TestPersonKey(t *testing.T) {
	for p, want := range map[Profile]string{
		{OpenID: "ou_1", UnionID: "on_1", UserID: "u1"}: "lark_union:on_1",
		{OpenID: "ou_1", UserID: "u1"}:                  "lark_user:u1",
		{OpenID: "ou_1"}:                                "",
	} {
		if got := p.PersonKey(); got != want {
			t.Errorf("%+v: %q, want %q", p, got, want)
		}
	}
}

func TestCardActionInboxItem(t *testing.T) {
	ev := &callback.CardActionTriggerEvent{Event: &callback.CardActionTriggerRequest{
		Operator: &callback.Operator{OpenID: "ou_owner"},
		Action:   &callback.CallBackAction{Tag: "button", Value: map[string]interface{}{"decision": "approve", "ref": "abc"}},
		Context:  &callback.Context{OpenMessageID: "om_card", OpenChatID: "oc_dm"},
	}}
	m, ok := mapCardAction(ev, "ou_owner", testNow)
	if !ok {
		t.Fatal("!ok")
	}
	m.ChatType = event.ChatDM
	item, ok := cardActionItem(m)
	if !ok {
		t.Fatal("a tap is an inbox item")
	}
	if item.MsgType != connectors.MsgTypeCardAction || item.ParentID != "lark:om_card" || item.SenderID != "ou_owner" ||
		item.ChatType != event.ChatDM || item.ChatID != "lark:oc_dm" || item.Reason != connectors.ReasonCardAction {
		t.Fatalf("item=%+v", item)
	}
	var value map[string]string
	if err := json.Unmarshal([]byte(item.Text), &value); err != nil || value["decision"] != "approve" || value["ref"] != "abc" {
		t.Fatalf("text=%q", item.Text)
	}
	// What was typed in the card's text box comes under its own key, and only that.
	ev.Event.Action.FormValue = map[string]interface{}{"input": "shorter", "decision": "approve"}
	ev.Event.Action.Value = map[string]interface{}{"decision": "feedback"}
	withWords, _ := mapCardAction(ev, "ou_owner", testNow)
	if item, _ := cardActionItem(withWords); item.Text != `{"decision":"feedback","input":"shorter"}` {
		t.Fatalf("text=%q", item.Text)
	}
	// A tap in a chat of unknown type is a group's: never taken for a direct chat.
	m.ChatType = "weird"
	if item, _ := cardActionItem(m); item.ChatType != event.ChatGroup {
		t.Fatalf("chat type %q", item.ChatType)
	}
	// Not a tap: a card the bot sent.
	if _, ok := cardActionItem(event.Message{Platform: event.PlatformLark, Kind: event.KindCard, ReplyTo: "lark:om_x",
		Sender: event.Sender{PlatformUserID: "ou_bot"}, Raw: json.RawMessage(`{"elements":[]}`)}); ok {
		t.Fatal("a card is not a tap")
	}
}
