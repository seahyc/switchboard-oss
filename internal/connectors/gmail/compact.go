package gmail

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	gmailapi "google.golang.org/api/gmail/v1"
)

// bulkTextMax is how much of a bulk mail's text is stored.
const bulkTextMax = 2000

// keptHeaders are the headers stored with a mail: who, when, threading, and
// what tells a list, a campaign or a system apart from a person (mailclass).
// The rest (Received, ARC, DKIM, authentication results) is transport detail.
var keptHeaders = map[string]bool{
	"from": true, "to": true, "cc": true, "bcc": true, "reply-to": true, "sender": true, "subject": true, "date": true,
	"message-id": true, "in-reply-to": true, "references": true, "delivered-to": true,
	"list-id": true, "list-unsubscribe": true, "list-unsubscribe-post": true, "precedence": true, "auto-submitted": true,
	"feedback-id": true, "x-sg-eid": true, "x-ses-outgoing": true, "x-mailgun-tag": true, "x-mailgun-sid": true,
	"x-campaign": true, "x-campaignid": true, "x-mc-user": true, "x-mandrill-user": true, "x-sfmc-stack": true,
	"x-csa-complaints": true, "x-marketoid": true, "x-auto-response-suppress": true, "content-type": true,
}

// compactRaw is the stored raw payload of a Gmail message: its ids, labels,
// snippet and size, the kept headers, and the part tree (types, file names,
// attachment ids and sizes) without the bodies. The text is in the event; an
// attachment is fetched by its id; the full message is one API call away.
func compactRaw(msg *gmailapi.Message) json.RawMessage {
	c := *msg
	c.Raw = ""
	c.Payload = compactPart(msg.Payload, true)
	b, _ := json.Marshal(&c)
	return b
}

func compactPart(p *gmailapi.MessagePart, top bool) *gmailapi.MessagePart {
	if p == nil {
		return nil
	}
	c := &gmailapi.MessagePart{PartId: p.PartId, MimeType: p.MimeType, Filename: p.Filename}
	for _, h := range p.Headers {
		if top && keptHeaders[strings.ToLower(h.Name)] {
			c.Headers = append(c.Headers, h)
		}
	}
	if p.Body != nil {
		c.Body = &gmailapi.MessagePartBody{AttachmentId: p.Body.AttachmentId, Size: p.Body.Size}
	}
	for _, sub := range p.Parts {
		c.Parts = append(c.Parts, compactPart(sub, false))
	}
	return c
}

func clipText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
