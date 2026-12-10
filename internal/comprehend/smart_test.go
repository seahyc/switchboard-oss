package comprehend

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSmartClientIsNilWithoutAnEndpoint(t *testing.T) {
	if c := NewSmartClient(SmartConfig{}); c != nil {
		t.Fatal("no endpoint means no client: there is no built-in default")
	}
	if c := NewSmartClient(SmartConfig{BaseURL: "   "}); c != nil {
		t.Fatal("a blank endpoint means no client")
	}
}

func TestSmartClientSendsModelAndOptionalKey(t *testing.T) {
	var gotAuth, gotModel, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotPath = r.Header.Get("Authorization"), r.URL.Path
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		gotModel = req.Model
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer srv.Close()

	c := NewSmartClient(SmartConfig{BaseURL: srv.URL + "/", MinInterval: time.Millisecond})
	out, err := c.Chat(context.Background(), "some-model", "system", "user", true)
	if err != nil || out != "ok" {
		t.Fatalf("out=%q err=%v", out, err)
	}
	if gotPath != "/v1/chat/completions" || gotModel != "some-model" || gotAuth != "" {
		t.Fatalf("path=%q model=%q auth=%q", gotPath, gotModel, gotAuth)
	}

	c = NewSmartClient(SmartConfig{BaseURL: srv.URL, APIKey: "k", MinInterval: time.Millisecond})
	if _, err := c.Chat(context.Background(), "some-model", "system", "user", false); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer k" {
		t.Fatalf("auth=%q", gotAuth)
	}

	if _, err := c.Chat(context.Background(), "", "system", "user", false); err == nil {
		t.Fatal("a call without a model must fail rather than pick one")
	}
}
