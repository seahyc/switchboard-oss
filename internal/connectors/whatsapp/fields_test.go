package whatsapp

import (
	"testing"

	"github.com/seahyc/switchboard-oss/internal/event"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func TestKeyOnly(t *testing.T) {
	skdm := &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("g")}
	ctx := &waE2E.MessageContextInfo{}
	cases := []struct {
		name string
		msg  *waE2E.Message
		want bool
	}{
		{"nil", nil, false},
		{"skdm", &waE2E.Message{SenderKeyDistributionMessage: skdm}, true},
		{"skdm+ctx", &waE2E.Message{SenderKeyDistributionMessage: skdm, MessageContextInfo: ctx}, true},
		{"text", &waE2E.Message{Conversation: proto.String("hi")}, false},
		{"text+skdm", &waE2E.Message{Conversation: proto.String("hi"), SenderKeyDistributionMessage: skdm}, false},
	}
	for _, c := range cases {
		if got := keyOnly(c.msg); got != c.want {
			t.Errorf("%s: keyOnly = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestAlbumChildIsMedia(t *testing.T) {
	var m event.Message
	msg := &waE2E.Message{AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
		ImageMessage: &waE2E.ImageMessage{Caption: proto.String("beach"), Mimetype: proto.String("image/jpeg")},
	}}}
	classify(&m, msg, mediaRefMessageKey{})
	if m.Kind != event.KindMedia || m.Text != "beach" || len(m.Attachments) != 1 {
		t.Fatalf("got kind=%q text=%q attachments=%d", m.Kind, m.Text, len(m.Attachments))
	}
}
