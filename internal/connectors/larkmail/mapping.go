package larkmail

import (
	"encoding/base64"
	"encoding/json"
	"html"
	"mime"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// larkAddr is a Lark mail address object ({"mail_address","name"}).
type larkAddr struct {
	MailAddress string `json:"mail_address"`
	Name        string `json:"name"`
}

// larkAttachment is the attachment metadata the message GET exposes. Lark does
// not return MIME type or size; MIME is inferred from the filename extension.
type larkAttachment struct {
	ID             string `json:"id"`
	Filename       string `json:"filename"`
	AttachmentType int    `json:"attachment_type"`
	IsInline       bool   `json:"is_inline"`
	CID            string `json:"cid"`
}

// larkMessage is the subset of the Lark Mail message object we map. Verified
// live: body_* are base64url (unpadded or padded) of UTF-8; internal_date is a
// ms-epoch string; smtp_message_id has no angle brackets; in_reply_to is a
// single "<id>"; references is a space-separated list of "<id>" (oldest first);
// reply_to is the Reply-To HEADER address (not a message id); message_state is
// 1=received, 2=sent.
type larkMessage struct {
	MessageID     string           `json:"message_id"`
	SMTPMessageID string           `json:"smtp_message_id"`
	ThreadID      string           `json:"thread_id"`
	FolderID      string           `json:"folder_id"`
	Subject       string           `json:"subject"`
	InternalDate  string           `json:"internal_date"`
	HeadFrom      larkAddr         `json:"head_from"`
	To            []larkAddr       `json:"to"`
	CC            []larkAddr       `json:"cc"`
	BCC           []larkAddr       `json:"bcc"`
	InReplyTo     string           `json:"in_reply_to"`
	References    string           `json:"references"`
	BodyPlainText string           `json:"body_plain_text"`
	BodyHTML      string           `json:"body_html"`
	Attachments   []larkAttachment `json:"attachments"`
}

// canonChatID encodes a Lark Mail thread as a canonical chat id:
// "larkmail:<account>:<threadId>" (mirrors gmail's canonChatID).
func canonChatID(account, threadID string) string {
	return event.PlatformLarkMail + ":" + account + ":" + threadID
}

// parseChatID splits "larkmail:<account>:<threadId>" into (account, threadID).
func parseChatID(chatID string) (account, threadID string) {
	rest := strings.TrimPrefix(chatID, event.PlatformLarkMail+":")
	if i := strings.LastIndexByte(rest, ':'); i >= 0 {
		return rest[:i], rest[i+1:]
	}
	return "", rest
}

// trimMsgID normalizes an RFC822 Message-ID exactly the way gmail's canonMsgID
// does: trim whitespace, then strip surrounding angle brackets.
func trimMsgID(rfc822ID string) string {
	return strings.Trim(strings.TrimSpace(rfc822ID), "<>")
}

// canonMsgID builds the canonical id "larkmail:<rfc822 message-id>". The key is
// byte-identical to gmail's ("gmail:<same key>") so the store can dedupe across
// mailboxes on the key. Falls back to the Lark message_id when empty.
func canonMsgID(rfc822ID, larkID string) string {
	id := trimMsgID(rfc822ID)
	if id == "" {
		id = larkID
	}
	return event.MakeID(event.PlatformLarkMail, id)
}

// decodeBody decodes a base64url body (padded or not; std alphabet tolerated).
func decodeBody(data string) string {
	if data == "" {
		return ""
	}
	data = strings.TrimRight(data, "=")
	if b, err := base64.RawURLEncoding.DecodeString(data); err == nil {
		return string(b)
	}
	if b, err := base64.RawStdEncoding.DecodeString(data); err == nil {
		return string(b)
	}
	return ""
}

var (
	reDropBlocks = regexp.MustCompile(`(?is)<(script|style|head)\b.*?</(script|style|head)>`)
	reBreaks     = regexp.MustCompile(`(?i)<\s*(br|/p|/div|/tr|/li|/h[1-6])\b[^>]*>`)
	reTags       = regexp.MustCompile(`(?s)<[^>]*>`)
	reSpaces     = regexp.MustCompile(`[ \t\r\f\v\x{a0}]+`)
	reNewlines   = regexp.MustCompile(`\s*\n\s*`)
)

// htmlToText strips tags and collapses whitespace.
func htmlToText(s string) string {
	s = reDropBlocks.ReplaceAllString(s, " ")
	s = reBreaks.ReplaceAllString(s, "\n")
	s = reTags.ReplaceAllString(s, " ")
	s = html.UnescapeString(s)
	s = reSpaces.ReplaceAllString(s, " ")
	s = reNewlines.ReplaceAllString(s, "\n")
	return strings.TrimSpace(s)
}

// bodyText returns the decoded plain-text body, falling back to stripped HTML.
func bodyText(m *larkMessage) string {
	if t := decodeBody(m.BodyPlainText); strings.TrimSpace(t) != "" {
		return t
	}
	return htmlToText(decodeBody(m.BodyHTML))
}

func addrEmail(a larkAddr) string { return strings.ToLower(strings.TrimSpace(a.MailAddress)) }

// parentID returns the canonical id of the In-Reply-To target: the in_reply_to
// header when present, else the last Message-ID in references.
func parentID(m *larkMessage) string {
	if id := trimMsgID(m.InReplyTo); id != "" {
		return event.MakeID(event.PlatformLarkMail, id)
	}
	fields := strings.FieldsFunc(m.References, func(r rune) bool { return r == ' ' || r == ',' || r == '\t' || r == '\n' })
	for i := len(fields) - 1; i >= 0; i-- {
		if id := trimMsgID(fields[i]); id != "" {
			return event.MakeID(event.PlatformLarkMail, id)
		}
	}
	return ""
}

func mapAttachments(in []larkAttachment, msgID string) []event.Attachment {
	var out []event.Attachment
	for _, a := range in {
		if a.Filename == "" {
			continue
		}
		mt := mime.TypeByExtension(strings.ToLower(filepath.Ext(a.Filename)))
		if i := strings.IndexByte(mt, ';'); i >= 0 {
			mt = mt[:i]
		}
		typ := "document"
		if strings.HasPrefix(mt, "image/") {
			typ = "image"
		}
		// Size is not exposed by the Lark message GET.
		ref := ""
		if a.ID != "" && msgID != "" {
			ref = attachmentRef{Message: msgID, Attachment: a.ID}.String()
		}
		out = append(out, event.Attachment{Type: typ, MIME: mt, Name: a.Filename, Ref: ref})
	}
	return out
}

// mapMessage normalizes a raw Lark Mail message object (the "message" value of
// GET /messages/{id}) into the canonical event. account is the owner's
// lowercased address. Returns ok=false when the payload is unusable.
func mapMessage(rawMsg []byte, account, src string, now time.Time) (event.Message, bool) {
	var lm larkMessage
	if err := json.Unmarshal(rawMsg, &lm); err != nil || (lm.MessageID == "" && lm.SMTPMessageID == "") {
		return event.Message{}, false
	}
	account = strings.ToLower(strings.TrimSpace(account))

	senderEmail := addrEmail(lm.HeadFrom)

	// Mentions follow gmail's convention: every To + Cc address (the email
	// analogue of @-mentions); the owner among them => "addressed to me".
	var mentions []string
	for _, a := range append(append([]larkAddr(nil), lm.To...), lm.CC...) {
		if e := addrEmail(a); e != "" {
			mentions = append(mentions, e)
		}
	}

	text := lm.Subject
	if body := bodyText(&lm); body != "" {
		if text != "" {
			text += "\n\n"
		}
		text += body
	}

	var ts time.Time
	if ms, err := strconv.ParseInt(strings.TrimSpace(lm.InternalDate), 10, 64); err == nil && ms > 0 {
		ts = time.UnixMilli(ms).UTC()
	}

	m := event.Message{
		ID:        canonMsgID(lm.SMTPMessageID, lm.MessageID),
		Platform:  event.PlatformLarkMail,
		AccountID: event.PlatformLarkMail + ":" + account,
		ChatID:    canonChatID(account, lm.ThreadID),
		ChatType:  event.ChatEmail,
		Sender: event.Sender{
			PlatformUserID: senderEmail,
			Email:          senderEmail,
			DisplayName:    lm.HeadFrom.Name,
			IsSelf:         senderEmail != "" && senderEmail == account,
		},
		TS:          ts,
		Kind:        event.KindText,
		Text:        text,
		ReplyTo:     parentID(&lm),
		ThreadID:    lm.ThreadID,
		Mentions:    mentions,
		Attachments: mapAttachments(lm.Attachments, lm.MessageID),
		Source:      src,
		IngestedAt:  now,
		Raw:         stripBodies(rawMsg),
	}
	return m, true
}

// stripBodies removes body_html and body_plain_text from the raw JSON (the
// bodies already live in Text) to keep Raw small.
func stripBodies(rawMsg []byte) json.RawMessage {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawMsg, &obj); err != nil {
		return nil
	}
	delete(obj, "body_html")
	delete(obj, "body_plain_text")
	b, _ := json.Marshal(obj)
	return b
}

// MapMessage maps one Lark Mail message object (the "message" value of
// GET /messages/{id}) for account as ingest does; src is the event's source
// tag. For tools and tests that need a mailbox's events without a running
// connector.
func MapMessage(rawMsg []byte, account, src string, now time.Time) (event.Message, bool) {
	return mapMessage(rawMsg, account, src, now)
}
