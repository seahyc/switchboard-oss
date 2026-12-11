package mailclass

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNormalBodyDropsQuotesAndSignature(t *testing.T) {
	a := NormalBody("Sounds good, see you at 3.\n\n-- \nAlice Tan\nExample Co")
	b := NormalBody("Sounds good,   see you at 3.\r\n\r\nOn Thu, 10 Dec 2026 at 09:14, YC <yc@example.com> wrote:\n> Can we move it?\n")
	c := NormalBody("Sounds good, see you at 3.\n> old text\n-----Original Message-----\nFrom: someone")
	if a != b || b != c || a != "soundsgoodseeyouat3" {
		t.Fatalf("%q %q %q", a, b, c)
	}
	if NormalBody("See https://one.example.com/") == NormalBody("See https://two.example.com/") {
		t.Fatal("links must stay in the body")
	}
}

func TestFingerprintsAcrossTheMinute(t *testing.T) {
	c := Copy{From: "Alice@Example.com", Recipients: []string{"b@example.com", "A@example.com"}, Subject: "Plan", Body: "hello there",
		Sent: time.Date(2026, 12, 10, 1, 14, 59, 0, time.UTC)}
	d := c
	d.From, d.Recipients, d.Sent = "alice@example.com", []string{"a@example.com", "b@example.com"}, c.Sent.Add(2*time.Second)
	fc, fd := Fingerprints(c), Fingerprints(d)
	if fc[0] == fd[0] || fc[0] != fd[1] || fd[0] != fc[2] {
		t.Fatalf("a copy a minute over must still meet: %v %v", fc, fd)
	}
	e := c
	e.Recipients = []string{"a@example.com"}
	if Fingerprints(e)[0] == fc[0] {
		t.Fatal("recipients are part of the key")
	}
	if Fingerprints(Copy{From: "", Body: "x"}) != nil || Fingerprints(Copy{From: "a@example.com"}) != nil {
		t.Fatal("no sender or no content: no key")
	}
}

func TestThreadRoot(t *testing.T) {
	g := json.RawMessage(`{"payload":{"headers":[{"name":"References","value":"<root@example.com> <mid@example.com>"},{"name":"In-Reply-To","value":"<mid@example.com>"}]}}`)
	if r := ThreadRoot("gmail", g, "me@example.com"); r != "root@example.com" {
		t.Fatal(r)
	}
	l := json.RawMessage(`{"in_reply_to":"<mid@example.com>"}`)
	if r := ThreadRoot("larkmail", l, "me@example.com"); r != "mid@example.com" {
		t.Fatal(r)
	}
	if r := ThreadRoot("larkmail", json.RawMessage(`{}`), "<me@example.com>"); r != "me@example.com" {
		t.Fatal(r)
	}
}

func TestCopyOfUsesTheDateHeader(t *testing.T) {
	g := json.RawMessage(`{"payload":{"headers":[{"name":"Date","value":"Thu, 10 Dec 2026 09:14:05 +0800"}]}}`)
	c := CopyOf("gmail", g, "a@example.com", nil, "Subject\n\nBody", time.Date(2026, 12, 10, 1, 20, 0, 0, time.UTC))
	if c.Sent.UTC() != time.Date(2026, 12, 10, 1, 14, 5, 0, time.UTC) || c.Subject != "Subject" || c.Body != "Body" {
		t.Fatalf("%+v", c)
	}
}
