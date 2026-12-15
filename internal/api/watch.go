package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// WatchBackend is implemented by a backend that runs watchers and decision
// models (internal/watch). Without it the watch endpoints answer 404.
type WatchBackend interface {
	Watch() *watch.Service
}

func (s *Server) watchRoutes() {
	for _, kind := range []string{"watchers", "models"} {
		k := kind
		s.mux.HandleFunc("GET /"+k, func(w http.ResponseWriter, r *http.Request) { s.handleWatchList(w, r, k) })
		s.mux.HandleFunc("GET /"+k+"/{name}", func(w http.ResponseWriter, r *http.Request) { s.handleWatchGet(w, r, k) })
		s.mux.HandleFunc("GET /"+k+"/{name}/versions", func(w http.ResponseWriter, r *http.Request) { s.handleWatchVersions(w, r, k) })
		s.mux.HandleFunc("PUT /"+k+"/{name}", func(w http.ResponseWriter, r *http.Request) { s.handleWatchPut(w, r, k) })
		s.mux.HandleFunc("DELETE /"+k+"/{name}", func(w http.ResponseWriter, r *http.Request) { s.handleWatchDelete(w, r, k) })
		s.mux.HandleFunc("POST /"+k+"/{name}/rollback", func(w http.ResponseWriter, r *http.Request) { s.handleWatchRollback(w, r, k) })
	}
	s.mux.HandleFunc("POST /watchers/dry-run", s.handleDryRun)
	s.mux.HandleFunc("POST /watchers/{name}/dry-run", s.handleDryRun)
	s.mux.HandleFunc("POST /decide/{model}", s.handleDecide)
	s.mux.HandleFunc("GET /watch/outcomes", s.handleOutcomes)
	s.mux.HandleFunc("POST /watch/outcomes/ack", s.handleOutcomesAck)
	s.mux.HandleFunc("POST /watch/outcomes/{id}/feedback", s.handleOutcomeFeedback)
	s.mux.HandleFunc("GET /watch/audit", s.handleWatchAudit)
	s.mux.HandleFunc("GET /watch/dlq", s.handleDLQ)
	s.mux.HandleFunc("POST /watch/dlq/replay", s.handleDLQReplay)
	s.mux.HandleFunc("GET /watch/status", s.handleWatchStatus)
	s.mux.HandleFunc("GET /subscribers/me/context", s.handleContextGet)
	s.mux.HandleFunc("PUT /subscribers/me/context", s.handleContextPut)
}

// watchPath reports whether a scoped credential may reach a watch endpoint:
// every one of them acts only on the caller's own subscriber.
func watchPath(r *http.Request) bool {
	p := r.URL.Path
	return p == "/watchers" || p == "/models" || strings.HasPrefix(p, "/watchers/") || strings.HasPrefix(p, "/models/") ||
		strings.HasPrefix(p, "/watch/") || strings.HasPrefix(p, "/decide/") || p == "/subscribers/me/context"
}

// watchSubject resolves whose watch objects a request is about: a scoped
// credential's own name, always; for the administrator (and, reading only,
// the read credential) the subscriber query parameter, which is required.
func (s *Server) watchSubject(w http.ResponseWriter, r *http.Request) (*watch.Service, string, string, bool) {
	wb, ok := s.be.(WatchBackend)
	if !ok || wb.Watch() == nil {
		writeErr(w, http.StatusNotFound, errors.New("watchers are not enabled on this daemon"))
		return nil, "", "", false
	}
	p := principalOf(r)
	if p.Scope != nil {
		return wb.Watch(), p.Name, p.Name, true
	}
	sub := r.URL.Query().Get("subscriber")
	if sub == "" {
		writeErr(w, http.StatusBadRequest, errors.New("subscriber is required (the administrator acts for a named subscriber)"))
		return nil, "", "", false
	}
	return wb.Watch(), sub, p.Name, true
}

func kindOf(k string) string {
	if k == "models" {
		return store.WatchKindModel
	}
	return store.WatchKindWatcher
}

func watchErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, watch.ErrInvalid):
		writeErr(w, http.StatusBadRequest, err)
	case errors.Is(err, store.ErrWatchVersion):
		writeErr(w, http.StatusConflict, err)
	case errors.Is(err, store.ErrWatchNotFound):
		writeErr(w, http.StatusNotFound, err)
	default:
		writeErr(w, http.StatusInternalServerError, err)
	}
}

func (s *Server) handleWatchList(w http.ResponseWriter, r *http.Request, kind string) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	objs, err := s.be.Store().WatchObjects(r.Context(), sub, kindOf(kind), r.URL.Query().Get("all") == "true")
	if err != nil {
		watchErr(w, err)
		return
	}
	if kind == "watchers" {
		objs = watch.Sorted(objs)
	}
	writeJSON(w, objs)
}

func (s *Server) handleWatchGet(w http.ResponseWriter, r *http.Request, kind string) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	objs, err := s.be.Store().WatchObjects(r.Context(), sub, kindOf(kind), true)
	if err != nil {
		watchErr(w, err)
		return
	}
	for _, o := range objs {
		if o.Name == r.PathValue("name") {
			writeJSON(w, o)
			return
		}
	}
	watchErr(w, store.ErrWatchNotFound)
}

func (s *Server) handleWatchVersions(w http.ResponseWriter, r *http.Request, kind string) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	vs, err := s.be.Store().WatchVersions(r.Context(), sub, kindOf(kind), r.PathValue("name"))
	if err != nil {
		watchErr(w, err)
		return
	}
	if len(vs) == 0 {
		watchErr(w, store.ErrWatchNotFound)
		return
	}
	writeJSON(w, vs)
}

// expectVersion reads ?expect_version= (the version the writer read; absent: any).
func expectVersion(r *http.Request) (int, error) {
	v := r.URL.Query().Get("expect_version")
	if v == "" {
		return -1, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("expect_version must be a version number")
	}
	return n, nil
}

func (s *Server) handleWatchPut(w http.ResponseWriter, r *http.Request, kind string) {
	svc, sub, actor, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	expect, err := expectVersion(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	note := r.URL.Query().Get("note")
	var v int
	if kind == "models" {
		v, err = svc.PutModel(r.Context(), sub, actor, r.PathValue("name"), body, note, expect)
	} else {
		v, err = svc.PutWatcher(r.Context(), sub, actor, r.PathValue("name"), body, note, expect)
	}
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]any{"name": r.PathValue("name"), "version": v})
}

func (s *Server) handleWatchDelete(w http.ResponseWriter, r *http.Request, kind string) {
	svc, sub, actor, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	expect, err := expectVersion(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	v, err := svc.Delete(r.Context(), sub, actor, kindOf(kind), r.PathValue("name"), r.URL.Query().Get("note"), expect)
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]any{"name": r.PathValue("name"), "version": v, "deleted": true})
}

func (s *Server) handleWatchRollback(w http.ResponseWriter, r *http.Request, kind string) {
	svc, sub, actor, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	to, err := strconv.Atoi(r.URL.Query().Get("to"))
	if err != nil || to < 1 {
		writeErr(w, http.StatusBadRequest, errors.New("to must be a version number"))
		return
	}
	v, err := svc.Rollback(r.Context(), sub, actor, kindOf(kind), r.PathValue("name"), to, r.URL.Query().Get("note"))
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]any{"name": r.PathValue("name"), "version": v, "restored": to})
}

// DryRunBody is the body of POST /watchers/dry-run: drafts by name (a spec,
// or {"deleted": true} to leave one out) put over the live set, or used alone
// when replace is set. POST /watchers/{name}/dry-run takes one watcher's spec.
type DryRunBody struct {
	Watchers map[string]json.RawMessage `json:"watchers,omitempty"`
	Models   map[string]json.RawMessage `json:"models,omitempty"`
	Replace  bool                       `json:"replace,omitempty"`
}

func (s *Server) handleDryRun(w http.ResponseWriter, r *http.Request) {
	svc, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	since := q.Get("since")
	if since == "" {
		since = "7d"
	}
	t, err := ParseSince(since, time.Now())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 256<<10))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var d DryRunBody
	if name := r.PathValue("name"); name != "" {
		d.Watchers = map[string]json.RawMessage{name: body}
	} else if len(body) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
			return
		}
	}
	set, err := svc.Draft(r.Context(), sub, d.Watchers, d.Models, d.Replace)
	if err != nil {
		watchErr(w, err)
		return
	}
	res, err := svc.DryRun(r.Context(), sub, set, watch.DryRunOptions{
		Since: t, MaxEvents: parseInt(q.Get("max"), 0), ModelCalls: parseInt(q.Get("model_calls"), 0), Samples: parseInt(q.Get("samples"), 0),
		IDs: splitIDs(q.Get("ids")),
	})
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleDecide(w http.ResponseWriter, r *http.Request) {
	svc, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	var body struct {
		EventID string `json:"event_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.EventID == "" {
		writeErr(w, http.StatusBadRequest, errors.New(`body: {"event_id": "<id>"}`))
		return
	}
	o, err := svc.DecideEvent(r.Context(), sub, r.PathValue("model"), body.EventID)
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, o)
}

// OutcomesPage is one read of a subscriber's decisions.
type OutcomesPage struct {
	Outcomes []store.Outcome `json:"outcomes"`
	Next     int64           `json:"next"`
}

// handleOutcomes reads decisions: GET /watch/outcomes?cursor=<name>|after=<id>
// &outcome=wake,digest&watcher=a,b&exclude_watcher=c&limit=&wait=<s>. A cursor never acknowledged starts at
// the newest decision (start=latest) or the first (start=earliest). next is
// what to acknowledge (POST /watch/outcomes/ack) once the page is handled.
func (s *Server) handleOutcomes(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	st := s.be.Store()
	q := r.URL.Query()
	var after int64
	switch {
	case q.Get("after") != "":
		n, err := strconv.ParseInt(q.Get("after"), 10, 64)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, errors.New("after must be an outcome id"))
			return
		}
		after = n
	case q.Get("cursor") != "":
		name := watch.OutcomeCursorName(q.Get("cursor"))
		pos, found, err := st.WatchCursor(r.Context(), sub, name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		switch {
		case found:
			after = pos
		case q.Get("start") == "earliest":
		default:
			if after, err = st.MaxOutcomeID(r.Context(), sub); err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
		}
	}
	list := func(v string) []string {
		var out []string
		for _, o := range strings.Split(v, ",") {
			if o = strings.TrimSpace(o); o != "" {
				out = append(out, o)
			}
		}
		return out
	}
	outs := list(q.Get("outcome"))
	limit := parseInt(q.Get("limit"), 100)
	wait := min(max(time.Duration(parseInt(q.Get("wait"), 0))*time.Second, 0), maxFeedWait)
	read := func() (OutcomesPage, error) {
		page := OutcomesPage{Next: after}
		head, err := st.MaxOutcomeID(r.Context(), sub)
		if err != nil {
			return page, err
		}
		os, err := st.Outcomes(r.Context(), store.OutcomeQuery{Subscriber: sub, After: after, Outcomes: outs, Watchers: list(q.Get("watcher")), NotWatchers: list(q.Get("exclude_watcher")), ChatID: q.Get("chat_id"), Limit: limit, Desc: q.Get("order") == "desc"})
		if err != nil {
			return page, err
		}
		page.Outcomes = os
		if q.Get("order") == "desc" {
			return page, nil // a look back, not a read to acknowledge
		}
		if len(os) == limit || len(os) > 0 && head < os[len(os)-1].ID {
			page.Next = os[len(os)-1].ID
		} else if head > after {
			page.Next = head
		}
		return page, nil
	}
	changed := st.OutcomesChanged()
	page, err := read()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if len(page.Outcomes) == 0 && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-changed:
			if page, err = read(); err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	writeJSON(w, page)
}

func (s *Server) handleOutcomesAck(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	var body struct {
		Cursor string `json:"cursor"`
		ID     int64  `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	if !store.ValidWatchName(body.Cursor) {
		writeErr(w, http.StatusBadRequest, store.ErrBadCursor)
		return
	}
	if err := s.be.Store().SetWatchCursor(r.Context(), sub, watch.OutcomeCursorName(body.Cursor), body.ID); err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]int64{"id": body.ID})
}

func (s *Server) handleOutcomeFeedback(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("id must be an outcome id"))
		return
	}
	var body struct {
		Useful *bool `json:"useful"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Useful == nil {
		writeErr(w, http.StatusBadRequest, errors.New(`body: {"useful": true|false}`))
		return
	}
	fb := "not_useful"
	if *body.Useful {
		fb = "useful"
	}
	if err := s.be.Store().OutcomeFeedback(r.Context(), sub, id, fb); err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]any{"id": id, "feedback": fb})
}

func (s *Server) handleWatchAudit(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	rows, err := s.be.Store().WatchAuditRows(r.Context(), sub, after, parseInt(r.URL.Query().Get("limit"), 100))
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, rows)
}

func (s *Server) handleDLQ(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	dl, err := s.be.Store().DeadLetters(r.Context(), sub, r.URL.Query().Get("all") == "true", parseInt(r.URL.Query().Get("limit"), 100))
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, dl)
}

func (s *Server) handleDLQReplay(w http.ResponseWriter, r *http.Request) {
	svc, sub, actor, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	var body struct {
		IDs []int64 `json:"ids"`
		All bool    `json:"all"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || (len(body.IDs) == 0 && !body.All) {
		writeErr(w, http.StatusBadRequest, errors.New(`body: {"ids": [..]} or {"all": true}`))
		return
	}
	res, err := svc.ReplayDeadLetters(r.Context(), sub, actor, body.IDs)
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleWatchStatus(w http.ResponseWriter, r *http.Request) {
	svc, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	st, err := svc.StatusOf(r.Context(), sub)
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, st)
}

func (s *Server) handleContextGet(w http.ResponseWriter, r *http.Request) {
	_, sub, _, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	text, at, err := s.be.Store().WatchContext(r.Context(), sub)
	if err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]string{"text": text, "updated_at": at})
}

func (s *Server) handleContextPut(w http.ResponseWriter, r *http.Request) {
	svc, sub, actor, ok := s.watchSubject(w, r)
	if !ok {
		return
	}
	var body struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	if err := svc.SetContext(r.Context(), sub, actor, body.Text); err != nil {
		watchErr(w, err)
		return
	}
	writeJSON(w, map[string]string{"text": body.Text})
}

// splitIDs reads a dry run's ids=a,b,c (empty: none).
func splitIDs(v string) []string {
	var ids []string
	for _, id := range strings.Split(v, ",") {
		if id = strings.TrimSpace(id); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}
