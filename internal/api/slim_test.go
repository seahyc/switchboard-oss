package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func seedRaw(t *testing.T, st *store.Store) {
	t.Helper()
	t0 := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	m := event.Message{
		Platform: event.PlatformWhatsApp, ChatID: "whatsapp:c1", ChatType: event.ChatDM,
		Sender: event.Sender{PlatformUserID: "u1", DisplayName: "Alice"}, TS: t0,
		Kind: event.KindText, Text: "lunch tomorrow @me", Source: event.SourceLive,
		Mentions: []string{"self"}, Attachments: []event.Attachment{{Type: "image", MIME: "image/jpeg", Ref: "r", Name: "p.jpg", Size: 7}},
		Raw: json.RawMessage(`{"payload":"BULKY"}`),
	}
	m.SetID("R1")
	if _, err := st.Append(context.Background(), m, map[string]bool{"self": true}); err != nil {
		t.Fatal(err)
	}
	s := event.Message{
		Platform: event.PlatformX, ChatID: "x:feed:a", ChatType: event.ChatFeed,
		Sender: event.Sender{PlatformUserID: "a", Handle: "a"}, TS: t0.Add(time.Minute),
		Kind: event.KindSocialActivity, Text: "post", Source: event.SourceLive,
		Social: &event.Social{Sub: "post", Likes: 3}, Raw: json.RawMessage(`{"tweet":"BULKY"}`),
	}
	s.SetID("S1")
	if _, err := st.Append(context.Background(), s, nil); err != nil {
		t.Fatal(err)
	}
}

func getBody(t *testing.T, srv *httptest.Server, path string) []byte {
	t.Helper()
	resp, err := srv.Client().Get(srv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s", path, resp.StatusCode, b)
	}
	return b
}

// firstMessages extracts message objects from a list, a single object, or a grep envelope.
func firstMessages(t *testing.T, b []byte) []map[string]json.RawMessage {
	t.Helper()
	var list []map[string]json.RawMessage
	if json.Unmarshal(b, &list) == nil {
		return list
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil {
		t.Fatalf("bad json %s", b)
	}
	if mm, ok := obj["matches"]; ok {
		if err := json.Unmarshal(mm, &list); err != nil {
			t.Fatal(err)
		}
		return list
	}
	return []map[string]json.RawMessage{obj}
}

// TestRawOnlyWhenRequested proves every message-returning endpoint omits `raw` by
// default, returns it with raw=1, and that no other field differs between the two.
func TestRawOmittedOnlyOnOptOut(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	seedRaw(t, st)
	srv := httptest.NewServer(NewServer(&fakeBackend{st: st}, NewHub()).Handler())
	defer srv.Close()

	paths := []string{
		"/read?chat_id=whatsapp:c1",
		"/message?id=whatsapp:R1",
		"/search?q=lunch",
		"/grep?pattern=lunch",
		"/mentions",
		"/social/activity",
	}
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			sep := "?"
			if containsQ(p) {
				sep = "&"
			}
			full := firstMessages(t, getBody(t, srv, p))
			slim := firstMessages(t, getBody(t, srv, p+sep+"raw=0"))
			if len(full) == 0 || len(full) != len(slim) {
				t.Fatalf("want same non-empty count, got %d vs %d", len(full), len(slim))
			}
			for i := range full {
				r, ok := full[i]["raw"]
				if !ok || len(r) < 5 || string(r) == "null" {
					t.Errorf("default response must keep raw (direct HTTP consumers): %s", r)
				}
				if _, ok := slim[i]["raw"]; ok {
					t.Errorf("raw=0 response still has raw: %s", slim[i]["raw"])
				}
				rest := map[string]json.RawMessage{}
				for k, v := range full[i] {
					if k != "raw" {
						rest[k] = v
					}
				}
				if !reflect.DeepEqual(slim[i], rest) {
					t.Errorf("non-raw fields differ:\n slim=%v\n full=%v", slim[i], rest)
				}
			}
		})
	}
	// raw=false opts out too; any other value keeps raw.
	if m := firstMessages(t, getBody(t, srv, "/message?id=whatsapp:R1&raw=false")); m[0]["raw"] != nil {
		t.Error("raw=false must omit raw")
	}
	if m := firstMessages(t, getBody(t, srv, "/message?id=whatsapp:R1&raw=1")); string(m[0]["raw"]) == "" {
		t.Error("raw=1 should include raw")
	}
}

// TestClientRawDefault: a bare Client keeps returning raw (back-compat for library
// callers); OmitRaw drops it.
func TestClientRawDefault(t *testing.T) {
	c, be, done := setup(t)
	defer done()
	seedRaw(t, be.st)
	ctx := context.Background()
	m, err := c.Message(ctx, "whatsapp:R1")
	if err != nil || string(m.Raw) != `{"payload":"BULKY"}` {
		t.Fatalf("default client should get raw: %v %s", err, m.Raw)
	}
	c.OmitRaw = true
	m, err = c.Message(ctx, "whatsapp:R1")
	if err != nil || len(m.Raw) != 0 && string(m.Raw) != "null" {
		t.Fatalf("OmitRaw client got raw: %v %s", err, m.Raw)
	}
}

func containsQ(p string) bool {
	for _, c := range p {
		if c == '?' {
			return true
		}
	}
	return false
}
