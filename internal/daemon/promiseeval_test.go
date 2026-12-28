//go:build promiseeval

package daemon

// The promise finder's offline evaluation: it reads messages from a private
// file (never in this repository), asks the real judge the finder's own
// questions through the watch broker, and writes every raw answer, so that
// thresholds can be chosen and a new judge model checked before a release.
//
//	PROMISE_EVAL_SET=/private/set.json PROMISE_EVAL_OUT=/private/out.jsonl \
//	PROMISE_EVAL_CACHE=/private/cache TYPESAFE_API_KEY=… \
//	CGO_ENABLED=0 go test -tags promiseeval -run TestPromiseEval ./internal/daemon/
//
// The set is a JSON array of {id, ts (RFC 3339), text, kind}.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// cachedJudge answers a request it has seen from the cache directory.
type cachedJudge struct{ dir string }

func (c cachedJudge) RoundTrip(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	sum := sha256.Sum256(body)
	path := filepath.Join(c.dir, hex.EncodeToString(sum[:])+".json")
	if data, err := os.ReadFile(path); err == nil {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data)), Header: http.Header{}}, nil
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	var res *http.Response
	var err error
	for try := 0; try < 4; try++ {
		if res, err = http.DefaultTransport.RoundTrip(req.Clone(req.Context())); err == nil && res.StatusCode < 429 {
			break
		}
		if res != nil {
			res.Body.Close()
		}
		time.Sleep(time.Duration(try+1) * 2 * time.Second)
		req.Body = io.NopCloser(bytes.NewReader(body))
	}
	if err != nil {
		return nil, err
	}
	data, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode == 200 {
		_ = os.WriteFile(path, data, 0o600)
	}
	res.Body = io.NopCloser(bytes.NewReader(data))
	return res, nil
}

type evalSentence struct {
	Text    string                  `json:"text"`
	P       float64                 `json:"p"`
	Due     string                  `json:"due,omitempty"`
	Assumed bool                    `json:"assumed,omitempty"`
	Choices map[string]watch.Answer `json:"choices,omitempty"`
}

type evalOut struct {
	ID        string         `json:"id"`
	P         float64        `json:"p"`
	Skipped   bool           `json:"skipped,omitempty"`
	Sentences []evalSentence `json:"sentences,omitempty"`
	Err       string         `json:"err,omitempty"`
}

func TestPromiseEval(t *testing.T) {
	setPath, outPath, cache, key := os.Getenv("PROMISE_EVAL_SET"), os.Getenv("PROMISE_EVAL_OUT"), os.Getenv("PROMISE_EVAL_CACHE"), os.Getenv("TYPESAFE_API_KEY")
	if setPath == "" || outPath == "" || cache == "" || key == "" {
		t.Skip("PROMISE_EVAL_SET, PROMISE_EVAL_OUT, PROMISE_EVAL_CACHE and TYPESAFE_API_KEY are needed")
	}
	raw, err := os.ReadFile(setPath)
	if err != nil {
		t.Fatal(err)
	}
	var set []struct {
		ID, TS, Text, Kind string
	}
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
	d, _ := accountBotDaemon(t)
	b, err := watch.NewBroker(watch.BrokerConfig{Store: d.store, JevKeyFile: keyFile, JevModel: os.Getenv("JEV_MODEL"),
		HTTP:   &http.Client{Timeout: time.Minute, Transport: cachedJudge{cache}},
		Grants: map[string]watch.Grant{"eval": {Scope: &store.Scope{}, Budget: watch.Budget{CallsPerMinute: 1 << 30, CallsPerDay: 1 << 30, USDPerDay: 1e9}}}})
	if err != nil {
		t.Fatal(err)
	}
	d.promiseJudge = b.Ask
	cfg := PromiseFind{Subscriber: "eval", Zone: time.FixedZone("SGT", 8*3600)}
	ctx := context.Background()
	outs := make([]evalOut, len(set))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i, s := range set {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			ts, _ := time.Parse(time.RFC3339Nano, s.TS)
			m := event.Message{ID: s.ID, Platform: event.PlatformLark, Kind: s.Kind, Text: s.Text, TS: ts}
			outs[i] = evalOne(ctx, d, cfg, m)
		}()
	}
	wg.Wait()
	f, err := os.OpenFile(outPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriter(f)
	for _, o := range outs {
		line, _ := json.Marshal(o)
		w.Write(append(line, '\n'))
	}
	w.Flush()
	f.Close()
}

// evalOne asks what the finder asks, but for every sentence of every message
// that is not plainly a no, so thresholds can be swept without asking again.
func evalOne(ctx context.Context, d *Daemon, cfg PromiseFind, m event.Message) evalOut {
	o := evalOut{ID: m.ID}
	if m.Kind == event.KindCard {
		o.Skipped = true
	}
	text := clipText(m.Text, 4000)
	view := map[string]any{"source": m.Platform, "kind": "message", "text": text}
	a, err := d.ask(ctx, cfg, view, map[string]watch.Question{"promise": {Instructions: promiseQuestion, Criteria: promiseCriteria}})
	if err != nil {
		o.Err = err.Error()
		return o
	}
	o.P = a["promise"].P
	if o.P < 0.15 {
		return o
	}
	sentences := splitSentences(text)
	scores, err := d.sentenceScores(ctx, cfg, view, sentences)
	if err != nil {
		o.Err = err.Error()
		return o
	}
	best := 0
	for i := range scores {
		if scores[i] > scores[best] {
			best = i
		}
	}
	for i, s := range sentences {
		es := evalSentence{Text: s, P: scores[i]}
		if scores[i] >= 0.3 || i == best {
			a, err := d.dueAnswers(ctx, cfg, text, s)
			if err != nil {
				o.Err = err.Error()
				return o
			}
			due, ok := dueFrom(a, m.TS.In(cfg.Zone))
			if !ok {
				due = endOfNextWorkingDay(m.TS.In(cfg.Zone))
			}
			es.Due, es.Assumed, es.Choices = due.In(cfg.Zone).Format("2006-01-02 15:04"), !ok, a
			for k, v := range es.Choices {
				v.Probs = nil
				es.Choices[k] = v
			}
		}
		o.Sentences = append(o.Sentences, es)
	}
	return o
}
