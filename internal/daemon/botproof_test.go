package daemon

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

const ownerChat = "telegram:user:900"

func proofDaemon(t *testing.T, proof BotRequestProof) (*Daemon, *fakeBotConnector) {
	t.Helper()
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}, BotRequests: BotRequests{Window: 2 * time.Hour}, BotRequestProof: proof})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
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
	fc.inbox(ctx, dmRequest("lark:om_s1", now.Add(-time.Minute)))
	if _, err := d.BotDecide(ctx, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("the bot alone approved a stranger: %v", err)
	}
	// A rejection needs no proof.
	if _, err := d.BotDecide(ctx, "lark:om_s1", store.BotRequestRejected, api.BotDecisionProof{}); err != nil {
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
			fc.inbox(ctx, dmRequest("lark:om_s1", now))
			at := now.Add(time.Minute)
			if c.before {
				at = now.Add(-time.Minute)
			}
			tgMessage(t, d, c.chat+":1", c.chat, c.parentSelf, c.parentText, "", at)
			tgMessage(t, d, c.chat+":2", c.chat, c.self, c.text, c.chat+":1", at.Add(time.Second))
			_, err := d.BotDecide(ctx, "lark:om_s1", store.BotRequestApproved, api.BotDecisionProof{})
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
			fc.inbox(ctx, dmRequest("lark:om_s1", now.Add(-time.Minute)))
			_, err := d.BotDecide(ctx, "lark:om_s1", store.BotRequestApproved, c.p)
			if c.ok != (err == nil) {
				t.Fatalf("ok=%v err=%v", c.ok, err)
			}
		})
	}
}
