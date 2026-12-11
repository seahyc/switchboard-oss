package mailclass

import (
	"encoding/json"
	"testing"
)

func gmailRaw(labels []string, headers map[string]string) json.RawMessage {
	var hs []map[string]string
	for k, v := range headers {
		hs = append(hs, map[string]string{"name": k, "value": v})
	}
	b, _ := json.Marshal(map[string]any{"labelIds": labels, "payload": map[string]any{"headers": hs}})
	return b
}

func TestOf(t *testing.T) {
	for _, c := range []struct {
		name, platform, from string
		raw                  json.RawMessage
		self                 bool
		kind                 string
		bulk                 bool
	}{
		{"colleague", "gmail", "ann@example.com", gmailRaw([]string{"CATEGORY_PERSONAL", "INBOX"}, nil), false, Person, false},
		{"own mail", "gmail", "me@example.com", gmailRaw(nil, nil), true, Self, false},
		{"group relays a person", "gmail", "ann@example.com", gmailRaw([]string{"CATEGORY_UPDATES"}, map[string]string{"List-Id": "<team.example.com>"}), false, Person, false},
		{"promotions tab", "gmail", "ann@shop.example", gmailRaw([]string{"CATEGORY_PROMOTIONS"}, nil), false, Promotion, true},
		{"social tab", "gmail", "x@social.example", gmailRaw([]string{"CATEGORY_SOCIAL"}, nil), false, Social, true},
		{"spam", "gmail", "ann@example.com", gmailRaw([]string{"SPAM"}, nil), false, Spam, true},
		{"newsletter through a sending service", "gmail", "writer@example.com",
			gmailRaw([]string{"CATEGORY_UPDATES"}, map[string]string{"List-Unsubscribe": "<mailto:u@x>", "Feedback-ID": "1:2:3"}), false, Newsletter, true},
		{"newsletter platform", "larkmail", "writer@substack.com", json.RawMessage(`{"label_ids":["OTHER"]}`), false, Newsletter, true}, // privacy-scan: allow email (a synthetic sender on a newsletter platform)
		{"bank alert", "gmail", "alerts@notify.bank.example", gmailRaw([]string{"CATEGORY_UPDATES"}, nil), false, Notification, false},
		{"no_reply underscore", "gmail", "no_reply@engage.example", gmailRaw(nil, nil), false, Notification, false},
		{"auto-submitted", "gmail", "jira@example.com", gmailRaw(nil, map[string]string{"Auto-Submitted": "auto-generated"}), false, Notification, false},
		{"signing request is not a newsletter", "larkmail", "dse@eumail.docusign.example", json.RawMessage(`{"label_ids":["UNREAD","OTHER"]}`), false, Notification, false},
		{"receipt domain", "larkmail", "you@orders.example", json.RawMessage(`{}`), false, Notification, false},
		{"lark important person", "larkmail", "ann@partner.example", json.RawMessage(`{"label_ids":["UNREAD","IMPORTANT"]}`), false, Person, false},
		{"lark risky", "larkmail", "ann@partner.example", json.RawMessage(`{"security_level":{"is_risk":true}}`), false, Spam, true},
		{"marketing local part", "larkmail", "newsletter@brand.example", json.RawMessage(`{}`), false, Newsletter, true},
	} {
		got := Of(c.platform, c.raw, c.from, c.self)
		if got.Kind != c.kind || got.Bulk != c.bulk {
			t.Errorf("%s: got %s bulk=%v (%v), want %s bulk=%v", c.name, got.Kind, got.Bulk, got.Reasons, c.kind, c.bulk)
		}
	}
	if c := Of("larkmail", json.RawMessage(`{"label_ids":["IMPORTANT"]}`), "ann@partner.example", false); !c.Important {
		t.Error("lark IMPORTANT not marked")
	}
	if c := Of("gmail", gmailRaw([]string{"CATEGORY_UPDATES"}, map[string]string{"List-Id": "<l>"}), "ann@example.com", false); !c.List {
		t.Error("list not marked")
	}
}
