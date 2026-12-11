package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

func watchFixture(t *testing.T) *feedServer {
	t.Helper()
	f := scopedFixture(t)
	subs := []Subscriber{
		{Name: "work", Scope: store.Scope{Accounts: []string{"gmail:bot@example.com", "lark:bot"}}},
		{Name: "home", Scope: store.Scope{Accounts: []string{"telegram:*"}, ExcludeChats: []string{"telegram:private"}}},
	}
	b, err := watch.NewBroker(watch.BrokerConfig{Store: f.st, Grants: WatchGrants(subs)})
	if err != nil {
		t.Fatal(err)
	}
	f.be.ws = watch.New(watch.Config{Store: f.st, Broker: b})
	return f
}

// Each subscriber manages only its own watchers, whatever it names; the read
// credential cannot write; the administrator acts for a named subscriber.
func TestWatchEndpointsAreOwnSubscriberOnly(t *testing.T) {
	f := watchFixture(t)
	w := `{"match":"true","action":"wake"}`
	if code, body := f.do(http.MethodPut, "/watchers/all", "work-token", w); code != 200 || !strings.Contains(body, `"version":1`) {
		t.Fatalf("work put = %d %s", code, body)
	}
	// ?subscriber= is ignored for a scoped credential: it still writes its own.
	if code, _ := f.do(http.MethodPut, "/watchers/sneaky?subscriber=home", "work-token", w); code != 200 {
		t.Fatalf("work put sneaky = %d", code)
	}
	_, body := f.do(http.MethodGet, "/watchers", "home-token", "")
	if strings.Contains(body, "sneaky") || strings.Contains(body, `"all"`) {
		t.Fatalf("home sees work's watchers: %s", body)
	}
	_, body = f.do(http.MethodGet, "/watchers?subscriber=home", "work-token", "")
	if !strings.Contains(body, "sneaky") {
		t.Fatalf("work lists its own: %s", body)
	}
	// Read credential: may read with a subscriber named, never write.
	if code, _ := f.do(http.MethodPut, "/watchers/x?subscriber=work", "reader", w); code != http.StatusForbidden {
		t.Fatalf("reader put = %d", code)
	}
	if code, _ := f.do(http.MethodGet, "/watchers", "admin", ""); code != http.StatusBadRequest {
		t.Fatalf("admin without subscriber = %d", code)
	}
	if code, body := f.do(http.MethodPut, "/watchers/fromyc?subscriber=home", "admin", w); code != 200 {
		t.Fatalf("admin put = %d %s", code, body)
	}
	_, body = f.do(http.MethodGet, "/watch/audit", "home-token", "")
	var audit []map[string]any
	json.Unmarshal([]byte(body), &audit)
	if len(audit) != 1 || audit[0]["actor"] != "admin" || audit[0]["name"] != "fromyc" {
		t.Fatalf("home audit = %s", body)
	}
	// Bad specs are 400, stale versions 409, rollback works.
	if code, _ := f.do(http.MethodPut, "/watchers/bad", "work-token", `{"match":"((","action":"wake"}`); code != 400 {
		t.Fatalf("bad jq = %d", code)
	}
	if code, _ := f.do(http.MethodPut, "/watchers/all?expect_version=0", "work-token", w); code != http.StatusConflict {
		t.Fatalf("stale = %d", code)
	}
	if code, body := f.do(http.MethodPost, "/watchers/all/rollback?to=1", "work-token", ""); code != 200 || !strings.Contains(body, `"version":2`) {
		t.Fatalf("rollback = %d %s", code, body)
	}
	// Dry run over the scoped feed: work sees only its two gmail sightings.
	code, body := f.do(http.MethodPost, "/watchers/all/dry-run?since=2026-06-01T00:00:00Z", "work-token", `{"match":"true","action":"drop"}`)
	if code != 200 {
		t.Fatalf("dry run = %d %s", code, body)
	}
	var dr watch.DryRunResult
	json.Unmarshal([]byte(body), &dr)
	if dr.Events == 0 || dr.Counts["drop"] != dr.Events-dr.Counts["wake"] || strings.Contains(body, "dinner") || strings.Contains(body, "private") {
		t.Fatalf("dry run result: %s", body)
	}
	// The context note and the outcome queue are per subscriber.
	if code, _ := f.do(http.MethodPut, "/subscribers/me/context", "work-token", `{"text":"closing the DD"}`); code != 200 {
		t.Fatalf("context = %d", code)
	}
	if _, body := f.do(http.MethodGet, "/subscribers/me/context", "home-token", ""); strings.Contains(body, "DD") {
		t.Fatalf("home sees work's note: %s", body)
	}
	if code, body := f.do(http.MethodGet, "/watch/outcomes?cursor=inbox&outcome=wake", "work-token", ""); code != 200 || !strings.Contains(body, `"outcomes":[]`) {
		t.Fatalf("outcomes = %d %s", code, body)
	}
	if code, _ := f.do(http.MethodPost, "/decide/nomodel", "work-token", `{"event_id":"gmail:private@x"}`); code != http.StatusNotFound {
		t.Fatalf("decide unknown model = %d", code)
	}
}

func TestWatchOffIs404(t *testing.T) {
	f := scopedFixture(t)
	if code, _ := f.do(http.MethodGet, "/watchers", "work-token", ""); code != http.StatusNotFound {
		t.Fatalf("watchers off = %d", code)
	}
}
