package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/store"
)

func TestAPICompressLog(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	srv := httptest.NewServer(NewServer(&fakeBackend{st: st}, NewHub()).Handler())
	defer srv.Close()
	c := &Client{base: srv.URL, http: srv.Client()}
	ctx := context.Background()
	parentID, _ := seedMisdirectedEdit(t, st)

	rep, err := c.CompressLog(ctx, store.CompressOptions{PauseMs: -1})
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	// New rows are already compressed and a log this small gets no dictionary.
	if !rep.Done || rep.EventsRewritten != 0 || rep.DictTrained {
		t.Fatalf("report: %+v", rep)
	}
	if m, ok, err := st.MessageByID(ctx, parentID); err != nil || !ok || len(m.Raw) == 0 {
		t.Fatalf("read after compress: ok=%v raw=%s err=%v", ok, m.Raw, err)
	}
	bad, err := srv.Client().Post(srv.URL+"/maintenance/compress-log", "application/json", strings.NewReader("{not json"))
	if err != nil {
		t.Fatal(err)
	}
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad body status = %d", bad.StatusCode)
	}
}
