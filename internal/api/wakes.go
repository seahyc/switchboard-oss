package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// Wakes hand work to an agent's runtime (docs/WAKES.md, store/wakes.go):
//
//	POST /wakes/<target>                     {id, …}   a program hands the target's runtime one wake
//	GET  /wakes?cursor=main&wait=<s>          the runtime reads its wakes from its cursor (or after=<seq>)
//	POST /wakes/ack     {seq, replay?}        the runtime acknowledges what it processed
//	POST /wakes/result  {seq, result}         the runtime says what came of one (a send's message id)
//	GET  /wakes/result?target=<t>&id=<id>     the producer reads that back
//	GET  /wakes/status                        every target's position (administrator and readers)
//
// A credential may post to the targets its wake_to lists, and read, acknowledge
// and answer the wakes of its own wake_target. Switchboard records who posted
// each wake from the credential, so a runtime knows which program handed it
// work; what a wake may do is the runtime's to decide.

// maxWakeBody bounds a posted wake (an event's text and outside content fit).
const maxWakeBody = 256 << 10

// maxWakeResult bounds a result.
const maxWakeResult = 16 << 10

var wakeID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

// wakePath reports whether a request is one of the wake endpoints.
func wakePath(r *http.Request) bool {
	p := r.URL.Path
	switch r.Method {
	case http.MethodGet:
		return p == "/wakes" || p == "/wakes/result" || p == "/wakes/status"
	case http.MethodPost:
		return p == "/wakes/ack" || p == "/wakes/result" || (strings.HasPrefix(p, "/wakes/") && !strings.Contains(p[len("/wakes/"):], "/"))
	}
	return false
}

func (s *Server) wakeRoutes() {
	s.mux.HandleFunc("GET /wakes", s.handleWakes)
	s.mux.HandleFunc("GET /wakes/status", s.handleWakeStatus)
	s.mux.HandleFunc("GET /wakes/result", s.handleWakeResultGet)
	s.mux.HandleFunc("POST /wakes/ack", s.handleWakeAck)
	s.mux.HandleFunc("POST /wakes/result", s.handleWakeResultPost)
	s.mux.HandleFunc("POST /wakes/{target}", s.handleWakePost)
}

// wakeAdmin reports whether the caller has every wake right: the
// administrator, or an in-process caller.
func wakeAdmin(p principal) bool { return p.Name == RoleAdmin || p.Name == "local" }

// ownTarget is the target whose wakes the caller reads: its wake_target, or
// for the administrator the target= parameter.
func ownTarget(r *http.Request) (string, error) {
	p := principalOf(r)
	if wakeAdmin(p) {
		t := r.URL.Query().Get("target")
		if !validName(t) {
			return "", errors.New("target required")
		}
		return t, nil
	}
	if !p.Wakes || p.WakeTarget == "" {
		return "", errors.New("this credential is no runtime: it has no wake_target")
	}
	return p.WakeTarget, nil
}

func (s *Server) handleWakePost(w http.ResponseWriter, r *http.Request) {
	target := r.PathValue("target")
	if target == "ack" || target == "result" || target == "status" || !validName(target) {
		writeErr(w, http.StatusNotFound, errors.New("unknown wake target"))
		return
	}
	p := principalOf(r)
	if !wakeAdmin(p) && !(p.Wakes && slices.Contains(p.WakeTo, target)) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("this credential may not wake %s (wake_to)", target))
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	var obj map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&obj); err != nil || obj == nil {
		writeErr(w, http.StatusBadRequest, errors.New("a wake is a JSON object"))
		return
	}
	var id string
	if err := json.Unmarshal(obj["id"], &id); err != nil || !wakeID.MatchString(id) {
		writeErr(w, http.StatusBadRequest, errors.New("id must be 1-128 of [A-Za-z0-9_.:-]"))
		return
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	seq, err := s.be.Store().AppendWake(r.Context(), target, id, p.Name, compact.Bytes(), time.Now())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]any{"seq": seq, "id": id, "target": target})
}

func (s *Server) handleWakes(w http.ResponseWriter, r *http.Request) {
	target, err := ownTarget(r)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	st := s.be.Store()
	q := r.URL.Query()
	var after int64
	switch {
	case q.Get("after") != "":
		n, err := strconv.ParseInt(q.Get("after"), 10, 64)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, errors.New("after must be a seq (a whole number, 0 or more)"))
			return
		}
		after = n
	case q.Get("cursor") == "main" || q.Get("cursor") == "":
		// A runtime that never acknowledged starts at the beginning: work handed
		// to it before it first came up is still its to do.
		seq, _, err := st.WakeCursor(r.Context(), target)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		after = seq
	default:
		writeErr(w, http.StatusBadRequest, errors.New(`a runtime has one cursor, "main"`))
		return
	}
	limit := parseInt(q.Get("limit"), store.MaxWakeLimit)
	wait := time.Duration(parseInt(q.Get("wait"), 0)) * time.Second
	wait = min(max(wait, 0), maxFeedWait)
	changed := st.WakesChanged() // before reading, so a post in between still wakes us
	page, err := st.Wakes(r.Context(), target, after, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if len(page.Wakes) == 0 && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
	poll:
		for len(page.Wakes) == 0 {
			select {
			case <-changed:
				// Maybe another target's wake: read again, and wait on until the deadline.
				changed = st.WakesChanged()
				if page, err = st.Wakes(r.Context(), target, after, limit); err != nil {
					writeErr(w, http.StatusInternalServerError, err)
					return
				}
			case <-timer.C:
				break poll
			case <-r.Context().Done():
				return
			}
		}
	}
	writeJSON(w, page)
}

// WakeAck is the body of POST /wakes/ack.
type WakeAck struct {
	Seq int64 `json:"seq"`
	// Replay moves the cursor back on purpose; otherwise an older seq is ignored.
	Replay bool `json:"replay,omitempty"`
}

func (s *Server) handleWakeAck(w http.ResponseWriter, r *http.Request) {
	target, err := ownTarget(r)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	var body WakeAck
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	st := s.be.Store()
	head, err := st.WakeHead(r.Context(), target)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if body.Seq < 0 || body.Seq > head {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("seq %d is outside 0..%d", body.Seq, head))
		return
	}
	stored, err := st.AckWakes(r.Context(), target, body.Seq, body.Replay)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if stored != body.Seq {
		writeJSON(w, map[string]any{"seq": stored, "stale": true})
		return
	}
	writeJSON(w, map[string]int64{"seq": stored})
}

// WakeResultBody is the body of POST /wakes/result.
type WakeResultBody struct {
	Seq    int64           `json:"seq"`
	Result json.RawMessage `json:"result"`
}

func (s *Server) handleWakeResultPost(w http.ResponseWriter, r *http.Request) {
	target, err := ownTarget(r)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	var body WakeResultBody
	if err := json.NewDecoder(io.LimitReader(r.Body, maxWakeResult+1024)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	var obj map[string]json.RawMessage
	if len(body.Result) == 0 || len(body.Result) > maxWakeResult || json.Unmarshal(body.Result, &obj) != nil || obj == nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("result is a JSON object of at most %d bytes", maxWakeResult))
		return
	}
	var compact bytes.Buffer
	_ = json.Compact(&compact, body.Result)
	if err := s.be.Store().SetWakeResult(r.Context(), target, body.Seq, compact.Bytes(), time.Now()); err != nil {
		status := http.StatusConflict
		if errors.Is(err, store.ErrNoWake) {
			status = http.StatusNotFound
		}
		writeErr(w, status, err)
		return
	}
	writeJSON(w, OKResult{OK: true})
}

func (s *Server) handleWakeResultGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target, id := q.Get("target"), q.Get("id")
	if !validName(target) || !wakeID.MatchString(id) {
		writeErr(w, http.StatusBadRequest, errors.New("target and id required"))
		return
	}
	p := principalOf(r)
	producer := ""
	if !wakeAdmin(p) {
		// A producer reads back only what it posted itself.
		if !(p.Wakes && slices.Contains(p.WakeTo, target)) {
			writeErr(w, http.StatusForbidden, fmt.Errorf("this credential may not wake %s (wake_to)", target))
			return
		}
		producer = p.Name
	}
	res, err := s.be.Store().WakeResultOf(r.Context(), target, id, producer)
	if errors.Is(err, store.ErrNoWake) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleWakeStatus(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	if p.Wakes && !wakeAdmin(p) {
		writeErr(w, http.StatusForbidden, errors.New("wake status is for the administrator and readers"))
		return
	}
	sts, err := s.be.Store().WakeStatuses(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]any{"targets": sts})
}
