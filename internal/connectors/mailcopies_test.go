package connectors_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	gmailapi "google.golang.org/api/gmail/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors/gmail"
	"github.com/seahyc/switchboard-oss/internal/connectors/larkmail"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/mailclass"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// One mail, as the two connectors really map it, reaching three mailboxes:
// the personal Gmail (To), the work Lark Mail (Cc), and a second Gmail that
// receives an auto-forwarded copy under a new Message-ID.

const (
	sent    = "Thu, 10 Dec 2026 09:14:05 +0800"
	sentMS  = "1796865270000" // Lark's internal_date: 25 s after the Date header
	body    = "Hi Sam,\n\nCan we move Friday's review to 3pm? The deck is at https://docs.example.com/d/42.\n\nThanks,\nAlice\n-- \nAlice Tan | Example Co"
	subject = "Moving Friday's review"
)

func gmailCopy(t *testing.T, account, msgID, gmailID string, extra ...*gmailapi.MessagePartHeader) event.Message {
	t.Helper()
	h := []*gmailapi.MessagePartHeader{
		{Name: "From", Value: "Alice Tan <alice@example.com>"},
		{Name: "To", Value: "yc@example.com"},
		{Name: "Cc", Value: "yc@example.org"},
		{Name: "Subject", Value: subject},
		{Name: "Date", Value: sent},
		{Name: "Message-ID", Value: "<" + msgID + ">"},
	}
	msg := &gmailapi.Message{
		Id: gmailID, ThreadId: "t-" + gmailID, LabelIds: []string{"INBOX", "CATEGORY_PERSONAL"},
		InternalDate: 1796865250000,
		Payload: &gmailapi.MessagePart{
			MimeType: "text/plain",
			Headers:  append(h, extra...),
			Body:     &gmailapi.MessagePartBody{Data: base64.URLEncoding.EncodeToString([]byte(body))},
		},
	}
	m, ok := gmail.MapMessage(msg, account, "live", time.Now())
	if !ok {
		t.Fatalf("gmail map failed")
	}
	return m
}

func larkCopy(t *testing.T, account, msgID string, extra map[string]any) event.Message {
	t.Helper()
	// Lark Mail renders the same mail from its HTML part.
	html := "<div>Hi Sam,</div><div><br></div><div>Can we move Friday&#39;s review to 3pm? The deck is at " +
		"<a href=\"https://docs.example.com/d/42\">https://docs.example.com/d/42</a>.</div><div><br></div>" +
		"<div>Thanks,<br>Alice</div><div>-- </div><div>Alice Tan | Example Co</div>"
	raw := map[string]any{
		"message_id": "lark-" + msgID, "smtp_message_id": "<" + msgID + ">", "thread_id": "lt1",
		"folder_id": "INBOX", "subject": subject, "internal_date": sentMS,
		"head_from": map[string]string{"mail_address": "alice@example.com", "name": "Alice Tan"},
		"to":        []map[string]string{{"mail_address": "yc@example.com"}},
		"cc":        []map[string]string{{"mail_address": "yc@example.org"}},
		"body_html": base64.RawURLEncoding.EncodeToString([]byte(html)),
	}
	for k, v := range extra {
		raw[k] = v
	}
	b, _ := json.Marshal(raw)
	m, ok := larkmail.MapMessage(b, account, "live", time.Now())
	if !ok {
		t.Fatalf("lark map failed")
	}
	return m
}

func sightings(t *testing.T, s *store.Store) map[string][]string {
	t.Helper()
	p, err := s.Feed(context.Background(), 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, e := range p.Entries {
		out[e.ID] = append(out[e.ID], e.AccountID)
	}
	return out
}

func TestOneMailInGmailLarkMailAndAForwardIsOneEventWithThreeSightings(t *testing.T) {
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	copies := []event.Message{
		gmailCopy(t, "yc@example.com", "CAF1x9q@mail.example.com", "g1"),
		larkCopy(t, "yc@example.org", "CAF1x9q@mail.example.com", nil),
		// The forwarder rewrote the Message-ID; the content is the same mail.
		gmailCopy(t, "yc.alt@example.com", "fwd-77a1@relay.example.net", "g2",
			&gmailapi.MessagePartHeader{Name: "X-Forwarded-For", Value: "yc@example.com yc.alt@example.com"}),
	}
	// The fallback key must not depend on which mailbox rendered the mail.
	fp := func(m event.Message) string {
		return mailclass.Fingerprints(mailclass.CopyOf(m.Platform, m.Raw, m.Sender.Email, m.Mentions, m.Text, m.TS))[0]
	}
	if a, b := fp(copies[0]), fp(copies[1]); a != b {
		t.Fatalf("gmail and lark mail fingerprints differ:\n%q\n%q", mailclass.NormalBody(copies[0].Text), mailclass.NormalBody(copies[1].Text))
	}
	for i, m := range copies {
		r, err := s.Append(ctx, m, nil)
		if err != nil {
			t.Fatal(err)
		}
		if r.Inserted != (i == 0) {
			t.Fatalf("copy %d inserted=%v", i, r.Inserted)
		}
	}
	// Reading the mailboxes again changes nothing.
	for _, m := range copies {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}

	got := sightings(t, s)
	if len(got) != 1 || len(got["gmail:CAF1x9q@mail.example.com"]) != 3 {
		t.Fatalf("want one event with three sightings, got %v", got)
	}
	accs := map[string]bool{}
	for _, a := range got["gmail:CAF1x9q@mail.example.com"] {
		accs[a] = true
	}
	for _, a := range []string{"gmail:yc@example.com", "larkmail:yc@example.org", "gmail:yc.alt@example.com"} {
		if !accs[a] {
			t.Fatalf("no sighting for %s: %v", a, got)
		}
	}
	if _, ok, _ := s.MessageByID(ctx, "gmail:fwd-77a1@relay.example.net"); ok {
		t.Fatalf("the forwarded copy was stored as its own event")
	}
}

func TestDistinctNoticesWithTheSameShapeStayTwo(t *testing.T) {
	// Two alerts from one sender in the same minute, to two mailboxes, that
	// differ only in the site they are about: not the same mail.
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	notice := func(account, msgID, site string) event.Message {
		m := gmailCopy(t, account, msgID, msgID)
		m.Sender.Email = "sc-noreply@example.com"
		m.Mentions = []string{account}
		m.Text = "New issue detected for " + site + "\n\nWe found a new Core Web Vitals issue on " + site + ". Open the report: https://search.example.com/r?resource=" + site
		return m
	}
	for _, m := range []event.Message{
		notice("yc@example.com", "n1@notices.example.com", "https://one.example.com/"),
		notice("yc@example.com", "n2@notices.example.com", "https://two.example.com/"),
	} {
		if r, err := s.Append(ctx, m, nil); err != nil || !r.Inserted {
			t.Fatalf("append %s: %v %v", m.ID, r, err)
		}
	}
	if got := sightings(t, s); len(got) != 2 {
		t.Fatalf("want two events, got %v", got)
	}
}

func TestMailThreadAcrossMailboxes(t *testing.T) {
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	orig := gmailCopy(t, "yc@example.com", "root-1@mail.example.com", "g1")
	// The owner answers from Lark Mail; only the work mailbox has the reply.
	reply := larkCopy(t, "yc@example.org", "reply-2@lark.example.org", map[string]any{
		"subject": "Re: " + subject, "head_from": map[string]string{"mail_address": "yc@example.org"},
		"to": []map[string]string{{"mail_address": "alice@example.com"}}, "cc": []map[string]string{},
		"in_reply_to": "<root-1@mail.example.com>", "references": "<root-1@mail.example.com>",
		"body_html": base64.RawURLEncoding.EncodeToString([]byte("<div>3pm works.</div>")),
	})
	for _, m := range []event.Message{orig, reply} {
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, from := range []string{orig.ID, reply.ID} {
		msgs, ok, err := s.MailThread(ctx, from, 0)
		if err != nil || !ok || len(msgs) != 2 || msgs[0].ID != orig.ID || msgs[1].ID != reply.ID {
			t.Fatalf("thread from %s = %v %v %+v", from, ok, err, msgs)
		}
	}
}
