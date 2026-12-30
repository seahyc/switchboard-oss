package api

import (
	"net/http"
	"strings"
)

// logRead writes who called the API and which part of it: a subscriber's name, "admin", "read", or
// "refused" for a missing or unknown credential. Only the first part of the path is written: the
// rest, and the query, can hold a sender's name or a searched word.
func logRead(r *http.Request, policy Policy) {
	if policy.ReadLog == nil || r.URL.Path == "/healthz" {
		return
	}
	who := "refused"
	if credential, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		if tokenEqual(credential, policy.AdminToken) {
			who = RoleAdmin
		} else if tokenEqual(credential, policy.ReadToken) {
			who = RoleRead
		} else if sub, ok := matchSubscriber(credential, policy.Subscribers); ok {
			who = sub.Name
		}
	}
	part, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if who == "refused" {
		part = "" // a stranger's words
	}
	policy.ReadLog.Info("api call", "who", who, "part", part)
}
