package telegram

import (
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// A Telegram edit update is the edited message itself, and its ReplyTo is the
// real reply parent. The edit must change that message, never the parent: a bot
// that streams an answer by editing its reply used to overwrite the question.
func TestAsEdit_TargetsTheEditedMessageNotItsReplyParent(t *testing.T) {
	ix := testIndex()
	sent := int(time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC).Unix())
	m := &tg.Message{
		ID:       501,
		Out:      true,
		PeerID:   &tg.PeerUser{UserID: aliceID},
		Date:     sent,
		EditDate: sent + 2,
		Message:  "ok go ahead",
	}
	m.SetReplyTo(&tg.MessageReplyHeader{ReplyToMsgID: 500})

	mapped := mapMessage(m, ix, event.SourceLive, ingestT)
	own, parent := mapped.ID, mapped.ReplyTo
	if own == "" || parent == "" || own == parent {
		t.Fatalf("mapped ids: own=%q parent=%q", own, parent)
	}

	got := event.NormalizeMutation(asEdit(mapped, ingestT))
	if got.Kind != event.KindEdit {
		t.Errorf("Kind = %q, want %q", got.Kind, event.KindEdit)
	}
	if got.TargetID != own {
		t.Errorf("TargetID = %q, want the edited message %q (parent is %q)", got.TargetID, own, parent)
	}
	if got.ReplyTo != parent {
		t.Errorf("ReplyTo = %q, want the real reply parent %q", got.ReplyTo, parent)
	}
	if !strings.HasPrefix(got.ID, own+":edit:") {
		t.Errorf("ID = %q, want an edit event of %q", got.ID, own)
	}
	if got.Text != "ok go ahead" {
		t.Errorf("Text = %q", got.Text)
	}
}

// Some edit updates carry no edit date. They are still edits of their own message.
func TestAsEdit_SetsEditedTSWhenTelegramOmitsIt(t *testing.T) {
	ix := testIndex()
	m := &tg.Message{
		ID:      502,
		PeerID:  &tg.PeerUser{UserID: aliceID},
		Date:    int(time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC).Unix()),
		Message: "streamed answer, second chunk",
	}
	m.SetReplyTo(&tg.MessageReplyHeader{ReplyToMsgID: 500})

	mapped := mapMessage(m, ix, event.SourceLive, ingestT)
	if mapped.EditedTS != nil {
		t.Fatal("precondition: a message without an edit date maps without EditedTS")
	}
	edited := asEdit(mapped, ingestT)
	if edited.EditedTS == nil || !edited.EditedTS.Equal(ingestT) {
		t.Fatalf("EditedTS = %v, want the observation time %v", edited.EditedTS, ingestT)
	}
	got := event.NormalizeMutation(edited)
	if got.Kind != event.KindEdit || got.TargetID != mapped.ID {
		t.Errorf("Kind=%q TargetID=%q, want an edit of %q", got.Kind, got.TargetID, mapped.ID)
	}
}

// A message that is not a reply keeps working as before.
func TestAsEdit_PlainMessage(t *testing.T) {
	ix := testIndex()
	sent := int(time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC).Unix())
	m := &tg.Message{ID: 503, PeerID: &tg.PeerUser{UserID: aliceID}, Date: sent, EditDate: sent + 5, Message: "fixed typo"}
	mapped := mapMessage(m, ix, event.SourceLive, ingestT)
	got := event.NormalizeMutation(asEdit(mapped, ingestT))
	if got.Kind != event.KindEdit || got.TargetID != mapped.ID || got.ReplyTo != "" {
		t.Errorf("Kind=%q TargetID=%q ReplyTo=%q, want an edit of %q with no parent", got.Kind, got.TargetID, got.ReplyTo, mapped.ID)
	}
}
