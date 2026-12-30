package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadLogNamesTheCallerAndNoContents(t *testing.T) {
	var out bytes.Buffer
	sum := sha256.Sum256([]byte("sub-credential"))
	h := SecureHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }), Policy{
		AdminToken: "admin-credential", ReadToken: "read-credential",
		Subscribers: []Subscriber{{Name: "money", TokenSHA256: hex.EncodeToString(sum[:])}},
		ReadLog:     slog.New(slog.NewTextHandler(&out, nil)),
	})
	for _, c := range []struct{ credential, path, want string }{
		{"sub-credential", "/search?q=secretword", "who=money part=search"},
		{"admin-credential", "/chats/secretword", "who=admin part=chats"},
		{"read-credential", "/feed", "who=read part=feed"},
		{"wrong-credential", "/secretword", `who=refused part=""`},
		{"", "/feed", `who=refused part=""`},
		{"", "/healthz", ""},
	} {
		out.Reset()
		r := httptest.NewRequest("GET", "http://localhost"+c.path, nil)
		if c.credential != "" {
			r.Header.Set("Authorization", "Bearer "+c.credential)
		}
		h.ServeHTTP(httptest.NewRecorder(), r)
		if got := out.String(); (c.want == "") != (got == "") || !strings.Contains(got, c.want) || strings.Contains(got, "secretword") || strings.Contains(got, "credential") {
			t.Errorf("%s: %q, want %q", c.path, got, c.want)
		}
	}
}
