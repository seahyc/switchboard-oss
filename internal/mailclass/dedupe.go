package mailclass

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/mail"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Copy is what makes two mails the same mail when their Message-IDs differ
// (an auto-forward rewrites it; a mail with none gets the mailbox's own id):
// sender, recipients, subject, the minute it was sent and the body without
// quoted history or signature. Only exact matches of all five count, so two
// alerts that differ in an amount, a site or an account stay two mails.
type Copy struct {
	From       string
	Recipients []string // To and Cc
	Subject    string
	Sent       time.Time // the Date header where the payload has it, else the event time
	Body       string
}

// Fingerprints are the keys of a mail's content for the minute it was sent and
// the minutes either side (a forwarded copy may carry a re-stamped date that
// crosses a minute): the first is the mail's own key, all three are looked up.
func Fingerprints(c Copy) []string {
	from := strings.ToLower(strings.TrimSpace(c.From))
	body := NormalBody(c.Body)
	if from == "" || (body == "" && strings.TrimSpace(c.Subject) == "") {
		return nil
	}
	rcpt := make([]string, 0, len(c.Recipients))
	for _, r := range c.Recipients {
		if r = strings.ToLower(strings.TrimSpace(r)); r != "" {
			rcpt = append(rcpt, r)
		}
	}
	sort.Strings(rcpt)
	subject := strings.Join(strings.Fields(strings.ToLower(c.Subject)), " ")
	minute := c.Sent.UTC().Unix() / 60
	key := func(m int64) string {
		h := sha256.New()
		for _, part := range []string{from, strings.Join(rcpt, ","), subject, strconv.FormatInt(m, 10), body} {
			h.Write([]byte(part))
			h.Write([]byte{0})
		}
		return "fp:" + hex.EncodeToString(h.Sum(nil)[:16])
	}
	return []string{key(minute), key(minute - 1), key(minute + 1)}
}

var (
	quoteIntro  = regexp.MustCompile(`(?i)^(on .{0,300}wrote:|在.{0,100}写道：|-+\s*original message\s*-+|-+\s*forwarded message\s*-+|from:\s.+|发件人[:：].*)$`)
	signatureRe = regexp.MustCompile(`^(--|-- |—|__+)$`)
	notAlnum    = regexp.MustCompile(`[^\p{L}\p{N}]+`)
)

// NormalBody is a body as compared across mailboxes: without quoted lines,
// the quoted history after "On … wrote:", or the signature after "-- "; then
// letters and digits only, lowercased, so line wrapping, spacing and
// punctuation from a different plain-text rendering do not matter. Links and
// addresses stay (as their letters), since they often are what tells two
// notices apart.
func NormalBody(body string) string {
	var b strings.Builder
	for _, line := range strings.Split(body, "\n") {
		l := strings.TrimSpace(line)
		if strings.HasPrefix(l, ">") {
			continue
		}
		if quoteIntro.MatchString(l) || signatureRe.MatchString(l) {
			break
		}
		b.WriteString(l)
		b.WriteByte(' ')
	}
	return notAlnum.ReplaceAllString(strings.ToLower(b.String()), "")
}

// CopyOf reads a Copy from a mail event's parts: the platform's raw payload
// (for the Date header), sender, recipients, text ("Subject\n\nbody") and time.
func CopyOf(platform string, raw json.RawMessage, from string, recipients []string, text string, ts time.Time) Copy {
	subject, body, _ := strings.Cut(text, "\n\n")
	c := Copy{From: from, Recipients: recipients, Subject: subject, Body: body, Sent: ts}
	if platform == "gmail" {
		if d := gmailHeader(raw, "date"); d != "" {
			if t, err := mail.ParseDate(d); err == nil {
				c.Sent = t
			}
		}
	}
	return c
}

// ThreadRoot is the Message-ID a mail's thread started with, the same in every
// mailbox: the first of References, else In-Reply-To, else its own id.
func ThreadRoot(platform string, raw json.RawMessage, own string) string {
	var refs, irt string
	switch platform {
	case "gmail":
		refs, irt = gmailHeader(raw, "references"), gmailHeader(raw, "in-reply-to")
	case "larkmail":
		var l struct {
			References string `json:"references"`
			InReplyTo  string `json:"in_reply_to"`
		}
		_ = json.Unmarshal(raw, &l)
		refs, irt = l.References, l.InReplyTo
	}
	split := func(s string) []string {
		return strings.FieldsFunc(s, func(r rune) bool { return r == ' ' || r == ',' || r == '\t' || r == '\n' || r == '\r' })
	}
	for _, s := range []string{refs, irt} {
		if f := split(s); len(f) > 0 {
			if id := strings.Trim(f[0], "<>"); id != "" {
				return id
			}
		}
	}
	return strings.Trim(own, "<>")
}

func gmailHeader(raw json.RawMessage, name string) string {
	var g struct {
		Payload struct {
			Headers []struct{ Name, Value string } `json:"headers"`
		} `json:"payload"`
	}
	_ = json.Unmarshal(raw, &g)
	for _, h := range g.Payload.Headers {
		if strings.EqualFold(h.Name, name) {
			return h.Value
		}
	}
	return ""
}
