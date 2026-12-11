// Package mailclass sorts a mail into what it is, from its headers, its
// mailbox's own labels and its sender, without reading the body: a person
// writing, an automated notification, or bulk (a promotion, a newsletter, a
// social-network digest, spam). Watchers see it as .mail, the media store
// skips bulk mail's attachments, and the store keeps bulk mail's text short.
//
// It is deterministic and cheap; whether a person's mail or a notification
// matters is left to the subscriber's watchers and decision models.
package mailclass

import (
	"encoding/json"
	"regexp"
	"strings"
)

// Kinds of mail.
const (
	Person       = "person"       // a person wrote it (or a mailing list relayed a person)
	Notification = "notification" // sent by a system: alerts, receipts, bookings, comments, sign-ins
	Newsletter   = "newsletter"   // a list mailing someone subscribed to
	Promotion    = "promotion"    // marketing
	Social       = "social"       // a social network's digest
	Spam         = "spam"         // the mailbox calls it spam or risky
	Self         = "self"         // the account's own mail (sent)
)

// Class is a mail's kind and the evidence for it.
type Class struct {
	Kind string `json:"kind"`
	// Bulk is a promotion, newsletter, social digest or spam: it never wakes
	// anyone, its attachments are not fetched, its stored text is clipped.
	Bulk bool `json:"bulk"`
	// Automated: sent by a system, not typed by a person.
	Automated bool `json:"automated"`
	// List: sent through a mailing list (List-Id or List-Unsubscribe).
	List bool `json:"list"`
	// Important is the mailbox's own importance mark (Gmail IMPORTANT, Lark
	// Mail's smart inbox IMPORTANT), when it has one.
	Important bool     `json:"important"`
	Labels    []string `json:"labels"`
	Reasons   []string `json:"reasons"`
	// Thread is the Message-ID the mail's thread started with (ThreadRoot),
	// the same in every mailbox. Set by callers that know the mail's id.
	Thread string `json:"thread,omitempty"`
}

// IsMail reports whether platform is a mail platform this package classifies.
func IsMail(platform string) bool { return platform == "gmail" || platform == "larkmail" }

var (
	// Local parts systems send from. Matched against the whole local part
	// (lowercased, "+tag" removed).
	automatedLocal = regexp.MustCompile(`^(` +
		`no[-_.]?reply.*|.*[-_.]?no[-_.]?reply|do[-_.]?not[-_.]?reply.*|nobody|` +
		`notifications?|notify|notice|.*alerts?|alert[-._].*|` +
		`mailer-daemon|postmaster|bounces?|bounce[-._].*|system|system-.*|` +
		`support|service|customer[-._]?(service|care|support)|help|helpdesk|admin|accounts?|security|` +
		`refunds?|refund[-._].*|.*[-._]ops|customer.*|dse|dse[-_.].*|` +
		`billing|invoices?|invoice[-._].*|receipts?|statements?|payments?|orders?|` +
		`booking|bookings|reservations?|.*flightinfo|flight[-._]?info|itinerary|` +
		`documents|datapoints|reports?|digest|updates?|feedback|surveys?|` +
		`calendar-notification|drive-shares-.*|comments-noreply|.*-noreply|` +
		`info|hello|hi|team|news|newsletters?|marketing|marcom|promo|promotions?|offers?|deals?|` +
		`community|events?|webinars?|learn|education|editor|editors` +
		`)$`)
	// Local parts of mail sent as a marketing list rather than a notification.
	bulkLocal = regexp.MustCompile(`^(newsletters?|news|marketing|marcom|promo|promotions?|offers?|deals?|hello|hi|community|webinars?|editor|editors)$`)
	// Sending subdomains of bulk senders: e.example.com, news.example.com, …
	// Alone it only marks the mail automated: a signing request or a receipt
	// comes from such domains too.
	bulkDomain = regexp.MustCompile(`^(e|em|email|emails|mail|mailer|news|newsletter|newsletters|info|marketing|mktg|promo|offers|your|campaign|send|mkt)\.`)
	// Newsletter platforms: whoever writes, it went to a list.
	newsletterDomain = regexp.MustCompile(`(^|\.)(substack\.com|beehiiv\.com|mailchimpapp\.net|mcsv\.net|convertkit-mail\d*\.com|ckarchive\.com|ghost\.io|buttondown\.email|mailerlite\.com|sendfox\.com|revue\.email|medium\.com|quora\.com)$`)
	// Sending subdomains of notification systems.
	noticeDomain = regexp.MustCompile(`^(notify|notice|notices|notifications|alerts|system|noreply|no-reply|orders?|transactions?|accounts?|billing|receipts?|bounce|bounces)\.`)
)

// Of classifies a mail of the given platform from its raw payload (Gmail's
// message, Lark Mail's message), the sender's address and whether the account
// itself sent it.
func Of(platform string, raw json.RawMessage, sender string, self bool) Class {
	c := Class{Kind: Person}
	if self {
		c.Kind = Self
		return c
	}
	local, domain := splitAddr(sender)
	var esp, listUnsub, precedenceBulk, autoSubmitted bool
	var gmailCategory string
	switch platform {
	case "gmail":
		var g struct {
			Labels  []string `json:"labelIds"`
			Payload struct {
				Headers []struct{ Name, Value string } `json:"headers"`
			} `json:"payload"`
		}
		_ = json.Unmarshal(raw, &g)
		for _, l := range g.Labels {
			switch {
			case strings.HasPrefix(l, "CATEGORY_"):
				gmailCategory = l
				c.Labels = append(c.Labels, l)
			case l == "SPAM":
				c.Labels = append(c.Labels, l)
				c.Kind = Spam
			case l == "IMPORTANT":
				c.Labels = append(c.Labels, l)
				c.Important = true
			}
		}
		for _, h := range g.Payload.Headers {
			v := strings.ToLower(strings.TrimSpace(h.Value))
			switch strings.ToLower(h.Name) {
			case "list-unsubscribe":
				listUnsub, c.List = true, true
			case "list-id":
				c.List = true
			case "precedence":
				if v == "bulk" || v == "junk" {
					precedenceBulk = true
				}
			case "auto-submitted":
				if v != "" && v != "no" {
					autoSubmitted = true
				}
			case "feedback-id", "x-sg-eid", "x-ses-outgoing", "x-mailgun-tag", "x-mailgun-sid", "x-campaign", "x-campaignid",
				"x-mc-user", "x-mandrill-user", "x-sfmc-stack", "x-csa-complaints", "x-marketoid":
				esp = true
			}
		}
	case "larkmail":
		var l struct {
			Labels   []string `json:"label_ids"`
			Security struct {
				IsRisk     bool   `json:"is_risk"`
				SpamBanner string `json:"spam_banner_type"`
			} `json:"security_level"`
		}
		_ = json.Unmarshal(raw, &l)
		for _, x := range l.Labels {
			switch x {
			case "IMPORTANT":
				c.Important = true
				c.Labels = append(c.Labels, x)
			case "OTHER", "SPAM":
				c.Labels = append(c.Labels, x)
			}
			if x == "SPAM" {
				c.Kind = Spam
			}
		}
		if l.Security.IsRisk || l.Security.SpamBanner != "" {
			c.Kind = Spam
			c.Reasons = append(c.Reasons, "flagged risky")
		}
	}
	if c.Kind == Spam {
		c.Bulk, c.Automated = true, true
		c.Reasons = append(c.Reasons, "spam")
		return c
	}

	autoLocal := automatedLocal.MatchString(local)
	if autoLocal {
		c.Reasons = append(c.Reasons, "system sender")
	}
	if noticeDomain.MatchString(domain) {
		autoLocal = true
		c.Reasons = append(c.Reasons, "notification domain")
	}
	bulkSender := bulkLocal.MatchString(local) || newsletterDomain.MatchString(domain)
	if bulkSender {
		c.Reasons = append(c.Reasons, "marketing sender")
	}
	bulkDom := bulkDomain.MatchString(domain)
	if bulkDom {
		c.Reasons = append(c.Reasons, "bulk-mail domain")
	}
	if esp {
		c.Reasons = append(c.Reasons, "bulk-mail service")
	}
	if listUnsub {
		c.Reasons = append(c.Reasons, "unsubscribe link")
	}
	if precedenceBulk {
		c.Reasons = append(c.Reasons, "precedence bulk")
	}
	if autoSubmitted {
		c.Reasons = append(c.Reasons, "auto-submitted")
	}
	c.Automated = autoLocal || bulkSender || bulkDom || esp || precedenceBulk || autoSubmitted

	switch gmailCategory {
	case "CATEGORY_PROMOTIONS":
		c.Kind, c.Bulk = Promotion, true
		c.Reasons = append(c.Reasons, "gmail promotions")
		return c
	case "CATEGORY_SOCIAL":
		c.Kind, c.Bulk = Social, true
		c.Reasons = append(c.Reasons, "gmail social")
		return c
	}
	switch {
	case !c.Automated && !listUnsub:
		// A person, including one writing through a mailing list (a Google
		// Group relays a colleague with List-Id).
		c.Kind = Person
	case listUnsub && (bulkSender || bulkDom || esp || precedenceBulk) && !autoSubmitted:
		// Mailed to a list by a sending service, with an unsubscribe link:
		// a newsletter or campaign, not a notice about something of yours.
		c.Kind, c.Bulk = Newsletter, true
	case bulkSender:
		c.Kind, c.Bulk = Newsletter, true
	default:
		c.Kind = Notification
	}
	return c
}

func splitAddr(addr string) (local, domain string) {
	addr = strings.ToLower(strings.TrimSpace(addr))
	local, domain, _ = strings.Cut(addr, "@")
	if i := strings.IndexByte(local, '+'); i > 0 {
		local = local[:i]
	}
	return local, domain
}
