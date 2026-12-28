package daemon

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

const ownerChat = "telegram:user:900"

func proofDaemon(t *testing.T, proof BotRequestProof) (*Daemon, *itemBotConnector) {
	t.Helper()
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}, BotRequests: BotRequests{Window: 2 * time.Hour}, BotRequestProof: proof})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	return d, fc
}

func tgMessage(t *testing.T, d *Daemon, id, chat string, self bool, text, replyTo string, ts time.Time) {
	t.Helper()
	m := event.Message{ID: id, Platform: event.PlatformTelegram, AccountID: "acct", ChatID: chat, ChatType: event.ChatDM,
		Sender: event.Sender{PlatformUserID: map[bool]string{true: "me", false: "bot"}[self], IsSelf: self},
		TS:     ts, Kind: event.KindText, Text: text, ReplyTo: replyTo, Source: "test"}
	if _, err := d.store.Append(context.Background(), m, nil); err != nil {
		t.Fatal(err)
	}
}

func dmRequest(id string, ts time.Time) connectors.BotInboxItem {
	return connectors.BotInboxItem{ID: id, Platform: event.PlatformLark, ChatID: "lark:oc_dm", ChatType: event.ChatDM, SenderID: "ou_stranger", Text: "hi", TS: ts.UTC().Format(time.RFC3339)}
}

func TestApprovalWithoutProofIsRefused(t *testing.T) {
	d, fc := proofDaemon(t, BotRequestProof{OwnerChats: []string{ownerChat}})
	ctx := context.Background()
	now := time.Now()
	fileItem(t, d, fc, dmRequest("lark:om_s1", now.Add(-time.Minute)))
	if _, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("the bot alone approved a stranger: %v", err)
	}
	// A rejection needs no proof.
	if _, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestRejected, api.BotDecisionProof{}); err != nil {
		t.Fatalf("reject: %v", err)
	}
}

func TestOwnerReplyProvesApproval(t *testing.T) {
	cases := []struct {
		name               string
		chat               string
		self               bool
		text, parentText   string
		parentSelf, before bool
		ok                 bool
	}{
		{"owner replies approve to the card", ownerChat, true, "Approve", "Lark request ... ref lark:om_s1", false, false, true},
		{"owner says yes", ownerChat, true, "yes!", "ref lark:om_s1", false, false, true},
		{"the bot's own message", ownerChat, false, "approve", "ref lark:om_s1", false, false, false},
		{"another chat", "telegram:user:901", true, "approve", "ref lark:om_s1", false, false, false},
		{"not an approval", ownerChat, true, "what is this?", "ref lark:om_s1", false, false, false},
		{"card for another request", ownerChat, true, "approve", "ref lark:om_s9", false, false, false},
		{"replying to the owner's own message", ownerChat, true, "approve", "ref lark:om_s1", true, false, false},
		{"before the request", ownerChat, true, "approve", "ref lark:om_s1", false, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, fc := proofDaemon(t, BotRequestProof{OwnerChats: []string{ownerChat}})
			ctx := context.Background()
			now := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
			fileItem(t, d, fc, dmRequest("lark:om_s1", now))
			at := now.Add(time.Minute)
			if c.before {
				at = now.Add(-time.Minute)
			}
			tgMessage(t, d, c.chat+":1", c.chat, c.parentSelf, c.parentText, "", at)
			tgMessage(t, d, c.chat+":2", c.chat, c.self, c.text, c.chat+":1", at.Add(time.Second))
			_, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{})
			if c.ok != (err == nil) {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
		})
	}
}

func TestApprovalWords(t *testing.T) {
	for _, w := range []string{"approve", "Approve.", "yes!", "OK 👍", "reply only", "go  ahead", "1"} {
		if !isApproval(w) {
			t.Errorf("%q is an approval", w)
		}
	}
	for _, w := range []string{"reject", "no", "approve someone else", "what?", ""} {
		if isApproval(w) {
			t.Errorf("%q is not an approval", w)
		}
	}
}

func TestSignedApproval(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	_, other, _ := ed25519.GenerateKey(nil)
	sign := func(k ed25519.PrivateKey, id, at string) string {
		return base64.StdEncoding.EncodeToString(ed25519.Sign(k, BotRequestSigned(id, "approve", at)))
	}
	now := time.Now().UTC()
	fresh := now.Format(time.RFC3339)
	stale := now.Add(-time.Hour).Format(time.RFC3339)
	cases := []struct {
		name string
		p    api.BotDecisionProof
		ok   bool
	}{
		{"signed by the console", api.BotDecisionProof{At: fresh, Sig: sign(priv, "lark:om_s1", fresh)}, true},
		{"another key", api.BotDecisionProof{At: fresh, Sig: sign(other, "lark:om_s1", fresh)}, false},
		{"another request's signature", api.BotDecisionProof{At: fresh, Sig: sign(priv, "lark:om_s2", fresh)}, false},
		{"stale", api.BotDecisionProof{At: stale, Sig: sign(priv, "lark:om_s1", stale)}, false},
		{"at changed after signing", api.BotDecisionProof{At: now.Add(time.Second).Format(time.RFC3339), Sig: sign(priv, "lark:om_s1", fresh)}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, fc := proofDaemon(t, BotRequestProof{Signers: []ed25519.PublicKey{pub}})
			ctx := context.Background()
			fileItem(t, d, fc, dmRequest("lark:om_s1", now.Add(-time.Minute)))
			_, err := d.DecideAs(ctx, botAccount, "lark:om_s1", store.BotRequestApproved, c.p)
			if c.ok != (err == nil) {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
		})
	}
}

const larkOwnerChat = "lark:oc_ownerdm"

// larkMessage archives a message in the owner's Lark direct chat with the bot as
// the bot's account does: the bot's own sends and the owner's messages are both
// is_self there, told apart by sender.
func larkMessage(t *testing.T, d *Daemon, m event.Message) {
	t.Helper()
	m.Platform, m.AccountID, m.ChatID, m.Source = event.PlatformLark, botAccount, larkOwnerChat, "test"
	if m.ChatType == "" {
		m.ChatType = event.ChatDM
	}
	if m.Kind == "" {
		m.Kind = event.KindText
	}
	if _, err := d.store.Append(context.Background(), m, nil); err != nil {
		t.Fatal(err)
	}
}

func TestLarkOwnerChatProvesApproval(t *testing.T) {
	owner := event.Sender{PlatformUserID: "ou_owner", IsSelf: true}
	bot := event.Sender{PlatformUserID: "ou_bot", IsSelf: true}
	tap := func(decision string) []json.RawMessage {
		b, _ := json.Marshal(map[string]any{"tag": "button", "value": map[string]string{"decision": decision, "ref": "k"}})
		return []json.RawMessage{b}
	}
	typed := func(words string) []json.RawMessage {
		b, _ := json.Marshal(map[string]any{"tag": "button", "value": map[string]string{"decision": "approve", "ref": "k"},
			"form_value": map[string]any{"input": words}})
		return []json.RawMessage{b}
	}
	cases := []struct {
		name  string
		card  event.Message
		reply event.Message
		ok    bool
	}{
		{"owner replies approve to the bot's card", event.Message{Sender: bot, Kind: event.KindCard, Text: "📥 ... ref lark:om_s1"},
			event.Message{Sender: owner, Text: "approve"}, true},
		{"card text archived only in the card", event.Message{Sender: bot, Kind: event.KindCard, UI: event.UI{Card: json.RawMessage(`{"elements":[[{"tag":"text","text":"ref lark:om_s1"}]]}`)}},
			event.Message{Sender: owner, Text: "ok"}, true},
		{"owner says act", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Text: "Act"}, true},
		{"owner taps approve", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Kind: event.KindCard, UI: event.UI{Buttons: tap("approve")}}, true},
		{"owner taps reply only", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Kind: event.KindCard, UI: event.UI{Buttons: tap("reply only")}}, true},
		{"owner taps approve, text box empty", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Kind: event.KindCard, UI: event.UI{Buttons: typed(" ")}}, true},
		{"owner taps approve with words typed: they ask for a change", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Kind: event.KindCard, UI: event.UI{Buttons: typed("approve")}}, false},
		{"owner taps reject", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Kind: event.KindCard, UI: event.UI{Buttons: tap("reject")}}, false},
		{"the bot's own approve, is_self", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: bot, Text: "approve"}, false},
		{"the bot's own tap", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: bot, Kind: event.KindCard, UI: event.UI{Buttons: tap("approve")}}, false},
		{"someone else's tap", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s1"},
			event.Message{Sender: event.Sender{PlatformUserID: "ou_x"}, Kind: event.KindCard, UI: event.UI{Buttons: tap("approve")}}, false},
		{"replying to the owner's own message", event.Message{Sender: owner, Text: "ref lark:om_s1"},
			event.Message{Sender: owner, Text: "approve"}, false},
		{"card for another request", event.Message{Sender: bot, Kind: event.KindCard, Text: "ref lark:om_s9"},
			event.Message{Sender: owner, Text: "approve"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d, fc := proofDaemon(t, BotRequestProof{OwnerChats: []string{larkOwnerChat}})
			now := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
			fileItem(t, d, fc, dmRequest("lark:om_s1", now))
			c.card.ID, c.card.TS = "lark:om_card", now.Add(time.Minute)
			larkMessage(t, d, c.card)
			c.reply.ID, c.reply.TS, c.reply.ReplyTo = "lark:om_reply", now.Add(2*time.Minute), "lark:om_card"
			larkMessage(t, d, c.reply)
			_, err := d.DecideAs(context.Background(), botAccount, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{})
			if c.ok != (err == nil) {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
		})
	}
}
