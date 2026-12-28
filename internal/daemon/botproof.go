package daemon

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Approval proof. Anything holding the bot account's credential can call POST
// /accounts/<account>/request, so "approve" from that credential alone is the bot vouching for
// itself: a prompt-injected turn could approve a stranger. With BotRequestProof
// set, an approval counts only with proof that the owner made it:
//
//   - the owner's own message, archived by Switchboard from the owner's
//     account (is_self, and not sent by the bot), in one of OwnerChats (the
//     owner's direct chats with the bot), sent after the request and in the
//     last ProofWindow, saying approve ("approve", "yes", "ok", "reply only",
//     "act", ...), and replying to a message of the bot's in that chat that
//     names the request's id. The bot cannot write such a message: it is not
//     the owner's account. On Lark the owner's tap on a button of that
//     message counts the same when the button's value says approve in
//     "decision": Lark reports who tapped, and only the owner's account is
//     is_self. Words typed in the card's text box make it no approval; or
//   - an Ed25519 signature by one of Signers over
//     "switchboard bot request\n<message id>\napprove\n<at>", with at (RFC 3339)
//     no older than ProofWindow and at most a minute ahead: a signer outside
//     the bot's reach (an owner console) that checked the owner itself.
//
// A rejection needs no proof: it only closes the request.
type BotRequestProof struct {
	OwnerChats  []string
	Signers     []ed25519.PublicKey
	ProofWindow time.Duration
}

const defaultProofWindow = 30 * time.Minute

func (p BotRequestProof) on() bool { return len(p.OwnerChats) > 0 || len(p.Signers) > 0 }

func (p BotRequestProof) window() time.Duration {
	if p.ProofWindow > 0 {
		return p.ProofWindow
	}
	return defaultProofWindow
}

// LoadBotRequestSigners reads Ed25519 public keys, one base64 (std or raw URL)
// key per line; blank lines and # comments are skipped.
func LoadBotRequestSigners(path string) ([]ed25519.PublicKey, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var keys []ed25519.PublicKey
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		raw, err := decodeB64(line)
		if err != nil || len(raw) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%s: not an Ed25519 public key: %q", path, line)
		}
		keys = append(keys, ed25519.PublicKey(raw))
	}
	return keys, nil
}

func decodeB64(s string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, fmt.Errorf("not base64")
}

// BotRequestSigned is what a signer signs for an approval.
func BotRequestSigned(msgID, decision, at string) []byte {
	return []byte("switchboard bot request\n" + msgID + "\n" + decision + "\n" + at)
}

// approvalWords are the owner's ways of saying yes (or "reply only") to a
// request card, after trailing ".!👍✅" and repeated spaces are removed.
var approvalWords = map[string]bool{
	"1": true, "approve": true, "approved": true, "yes": true, "y": true, "ok": true, "okay": true, "go": true,
	"go ahead": true, "lgtm": true, "do it": true, "sure": true, "answer it": true,
	"2": true, "reply only": true, "reply-only": true, "approve as reply only": true, "approve reply only": true,
	"answer only": true, "just reply": true,
	// "Act": approve, and do what the request asks as the owner would.
	"4": true, "act": true, "act on it": true, "approve and act": true, "approve to act": true, "approve act": true,
	"take it on": true, "handle it": true, "do it for them": true,
}

func isApproval(text string) bool {
	t := strings.Join(strings.Fields(strings.ToLower(text)), " ")
	t = strings.TrimRight(t, ".!👍✅")
	return approvalWords[strings.TrimSpace(t)]
}

// proveApproval returns nil when the approval of item carries owner proof.
//
// botID is the bot's own user id on the platform (its account without the
// platform prefix): its messages are never the owner's, whatever their
// is_self says (a bot account archives its own sends as is_self).
func (d *Daemon) proveApproval(ctx context.Context, item connectors.BotInboxItem, botID string, proof api.BotDecisionProof) error {
	p := d.botProof
	now := time.Now()
	if proof.Sig != "" || proof.At != "" {
		at, err := time.Parse(time.RFC3339, proof.At)
		if err != nil {
			return fmt.Errorf("%w: approval proof: bad at", connectors.ErrBotNotAllowed)
		}
		if now.Sub(at) > p.window() || at.Sub(now) > time.Minute {
			return fmt.Errorf("%w: approval proof: at is outside the window", connectors.ErrBotNotAllowed)
		}
		sig, err := decodeB64(proof.Sig)
		if err != nil {
			return fmt.Errorf("%w: approval proof: bad signature", connectors.ErrBotNotAllowed)
		}
		for _, k := range p.Signers {
			if ed25519.Verify(k, BotRequestSigned(item.ID, "approve", proof.At), sig) {
				return nil
			}
		}
		return fmt.Errorf("%w: approval proof: no signer's signature", connectors.ErrBotNotAllowed)
	}
	since := now.Add(-p.window())
	if ts, err := time.Parse(time.RFC3339, item.TS); err == nil && ts.After(since) {
		since = ts
	}
	for _, chat := range p.OwnerChats {
		msgs, err := d.store.Read(ctx, chat, since, 500)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			if d.ownerApproved(ctx, m, chat, item.ID, botID, since) {
				d.log.Info("bot request approval proven", "id", item.ID, "by", m.ID)
				return nil
			}
		}
	}
	return fmt.Errorf("%w: no approval from the owner for %s: the owner replies \"approve\" to the request's card in their chat with the bot (it may take a few seconds to arrive)", connectors.ErrBotNotAllowed, item.ID)
}

func (d *Daemon) ownerApproved(ctx context.Context, m event.Message, chat, requestID, botID string, since time.Time) bool {
	if !m.Sender.IsSelf || m.ChatID != chat || m.TS.Before(since) || m.ReplyTo == "" {
		return false
	}
	if botID != "" && m.Sender.PlatformUserID == botID {
		return false
	}
	if m.Kind == event.KindCard {
		if !tapApproves(m) {
			return false
		}
	} else if !isApproval(m.Text) {
		return false
	}
	parent, ok, err := d.store.MessageByID(ctx, m.ReplyTo)
	if err != nil || !ok {
		return false
	}
	byBot := !parent.Sender.IsSelf || (botID != "" && parent.Sender.PlatformUserID == botID)
	return byBot && parent.Sender.PlatformUserID != m.Sender.PlatformUserID && parent.ChatID == chat &&
		names(parent, requestID)
}

// tapApproves says whether a card tap's button value approves: a "decision"
// that isApproval accepts, with nothing typed in the card's text box (words say
// what should change, so they never approve).
func tapApproves(m event.Message) bool {
	for _, b := range m.UI.Buttons {
		var action struct {
			Value map[string]any `json:"value"`
			Form  map[string]any `json:"form_value"`
		}
		if json.Unmarshal(b, &action) != nil {
			continue
		}
		if words, _ := action.Form[connectors.BotInputKey].(string); strings.TrimSpace(words) != "" {
			continue
		}
		if decision, ok := action.Value["decision"].(string); ok && isApproval(decision) {
			return true
		}
	}
	return false
}

// names says whether a message names id: in its text, or in its card (a
// card's text may be archived only there).
func names(m event.Message, id string) bool {
	return id != "" && (strings.Contains(m.Text, id) || strings.Contains(string(m.UI.Card), id))
}
