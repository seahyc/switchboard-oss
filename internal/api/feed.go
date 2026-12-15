package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// principal is who presented the request's credential: a name that keys its
// feed cursors, and the scope of what it may see (nil: everything).
type principal struct {
	Name  string
	Scope *store.Scope
	// WakeTo and WakeTarget: the subscriber's wake rights (wakes.go). Wakes
	// marks a principal they were set for; the administrator has every right.
	WakeTo     []string
	WakeTarget string
	Wakes      bool
}

type principalKey struct{}

func withPrincipal(ctx context.Context, p principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// principalOf returns the request's principal. A request that did not pass
// through SecureHandler (in-process tests) is the unscoped "local".
func principalOf(r *http.Request) principal {
	if p, ok := r.Context().Value(principalKey{}).(principal); ok {
		return p
	}
	return principal{Name: "local"}
}

// maxFeedWait bounds a long poll.
const maxFeedWait = 30 * time.Second

// handleFeed reads the durable feed: GET /feed?after=<seq>&limit=<n>&wait=<seconds>.
// Without after, since=<RFC3339 time, or an age such as 7d or 36h> replays from
// the first row written at or after that time. Without either, a named cursor
// (cursor=<name>) supplies the position; a cursor never acknowledged starts at
// the head (start=latest, the default) or at the beginning (start=earliest).
// partition=<k>/<n> returns only the chats whose stable hash falls in partition
// k of n (store.ChatPartition), so n workers each keep one chat's order. wait
// long-polls up to 30 seconds when nothing is new. The response's next is what
// to acknowledge once the page is processed; gap is set when retention pruned
// rows the position had not reached.
func (s *Server) handleFeed(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	p := principalOf(r)
	st := s.be.Store()
	var after int64
	switch {
	case q.Get("after") != "":
		n, err := strconv.ParseInt(q.Get("after"), 10, 64)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("after must be a seq (a whole number, 0 or more)"))
			return
		}
		after = n
	case q.Get("since") != "":
		t, err := ParseSince(q.Get("since"), time.Now())
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		seq, err := st.FeedSeqAt(r.Context(), t)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		after = seq
	case q.Get("cursor") != "":
		seq, ok, err := st.FeedCursor(r.Context(), p.Name, q.Get("cursor"))
		if errors.Is(err, store.ErrBadCursor) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		switch {
		case ok:
			after = seq
		case q.Get("start") == "earliest":
			after = 0
		case q.Get("start") == "" || q.Get("start") == "latest":
			head, err := st.FeedHead(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			after = head
		default:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("start is earliest or latest"))
			return
		}
	default:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("after, since or cursor required"))
		return
	}
	var opts store.FeedOpts
	if v := q.Get("partition"); v != "" {
		k, n, err := parsePartition(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		opts.Partition, opts.Partitions = k, n
	}
	limit := parseInt(q.Get("limit"), 100)
	wait := time.Duration(parseInt(q.Get("wait"), 0)) * time.Second
	wait = min(max(wait, 0), maxFeedWait)

	changed := st.FeedChanged() // before reading, so a write in between still wakes us
	page, err := st.FeedWith(r.Context(), after, limit, p.Scope, opts)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if len(page.Entries) == 0 && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-changed:
			page, err = st.FeedWith(r.Context(), page.Next, limit, p.Scope, opts)
			if err != nil {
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

// FeedAck is the body of POST /feed/ack.
type FeedAck struct {
	Cursor string `json:"cursor"`
	Seq    int64  `json:"seq"`
	// Replay moves the cursor back to Seq. Without it an acknowledgement older
	// than the stored cursor is ignored (answered with "stale": true).
	Replay bool `json:"replay,omitempty"`
}

// handleFeedAck stores the caller's named cursor: POST /feed/ack {"cursor","seq"}.
// A cursor belongs to the credential that set it. It only moves forward: a late
// acknowledgement older than the stored one is ignored and the answer says so
// ({"seq": <stored>, "stale": true}); {"replay": true} moves it back on purpose.
func (s *Server) handleFeedAck(w http.ResponseWriter, r *http.Request) {
	var body FeedAck
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	st := s.be.Store()
	head, err := st.FeedHead(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if body.Seq > head {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("seq %d is past the feed head %d", body.Seq, head))
		return
	}
	stored, err := st.SetFeedCursor(r.Context(), principalOf(r).Name, body.Cursor, body.Seq, body.Replay)
	if err != nil {
		if errors.Is(err, store.ErrBadCursor) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if stored != body.Seq {
		writeJSON(w, map[string]any{"seq": stored, "stale": true})
		return
	}
	writeJSON(w, map[string]int64{"seq": stored})
}

// handleFeedCursors lists cursors and their lag: the caller's own, or every
// subscriber's for the administrator.
func (s *Server) handleFeedCursors(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	who := p.Name
	if p.Name == RoleAdmin || p.Name == "local" {
		who = r.URL.Query().Get("subscriber")
	}
	cs, err := s.be.Store().FeedCursors(r.Context(), who)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, cs)
}

// handleDeleteFeedCursor retires a cursor nothing reads any more
// (DELETE /feed/cursors?subscriber=&name=, the administrator only): it stops
// counting as lag. 404 when there is none.
func (s *Server) handleDeleteFeedCursor(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sub, name := q.Get("subscriber"), q.Get("name")
	if sub == "" || name == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("subscriber and name required"))
		return
	}
	ok, err := s.be.Store().DeleteFeedCursor(r.Context(), sub, name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no cursor %s/%s", sub, name))
		return
	}
	writeJSON(w, map[string]any{"deleted": true, "subscriber": sub, "name": name})
}

// handleAccounts lists the connected accounts the archive has events from,
// limited to the caller's scope.
func (s *Server) handleAccounts(w http.ResponseWriter, r *http.Request) {
	accs, err := s.be.Store().Accounts(r.Context(), principalOf(r).Scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, accs)
}

// ParseSince reads a replay start: an RFC3339 time, or an age before now such
// as 90m, 36h or 7d.
func ParseSince(v string, now time.Time) (time.Time, error) {
	v = strings.TrimSpace(v)
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return t, nil
	}
	if d, ok := strings.CutSuffix(v, "d"); ok {
		if n, err := strconv.Atoi(d); err == nil && n >= 0 && n <= 3650 {
			return now.Add(-time.Duration(n) * 24 * time.Hour), nil
		}
	}
	if d, err := time.ParseDuration(v); err == nil && d >= 0 {
		return now.Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("since must be an RFC3339 time or an age such as 7d or 36h")
}

func parsePartition(v string) (int, int, error) {
	a, b, ok := strings.Cut(v, "/")
	k, err1 := strconv.Atoi(a)
	n, err2 := strconv.Atoi(b)
	if !ok || err1 != nil || err2 != nil || n < 1 || n > 256 || k < 0 || k >= n {
		return 0, 0, fmt.Errorf("partition is k/n with 0 <= k < n <= 256")
	}
	return k, n, nil
}
