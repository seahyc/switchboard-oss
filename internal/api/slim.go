package api

import (
	"encoding/json"
	"net/http"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// wantRaw reports whether to include each message's bulky platform payload. It is
// included unless the request opts out with ?raw=0 (or false), so direct HTTP
// consumers keep their historical responses; the agent-facing CLI opts out.
func wantRaw(r *http.Request) bool {
	v := r.URL.Query().Get("raw")
	return v != "0" && v != "false"
}

// slimMessage marshals exactly like event.Message except that the "raw" key is omitted
// when empty: the outer Raw field shadows the embedded one (shallower depth wins).
type slimMessage struct {
	event.Message
	Raw json.RawMessage `json:"raw,omitempty"`
}

func slimMessages(msgs []event.Message) []slimMessage {
	if msgs == nil {
		return nil // keep `null` vs `[]` identical to the unslimmed encoding
	}
	out := make([]slimMessage, len(msgs))
	for i, m := range msgs {
		out[i] = slimMessage{Message: m}
	}
	return out
}

// writeMessages writes a []event.Message response. The store keeps raw platform
// payloads in event_log, so they are attached here unless the request passes
// ?raw=0, in which case the raw key is dropped.
func (s *Server) writeMessages(w http.ResponseWriter, r *http.Request, msgs []event.Message) {
	if wantRaw(r) {
		if err := s.be.Store().AttachRaw(r.Context(), msgs); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, msgs)
		return
	}
	writeJSON(w, slimMessages(msgs))
}

// writeMessage is writeMessages for a single message.
func (s *Server) writeMessage(w http.ResponseWriter, r *http.Request, m event.Message) {
	if wantRaw(r) {
		one := []event.Message{m}
		if err := s.be.Store().AttachRaw(r.Context(), one); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, one[0])
		return
	}
	writeJSON(w, slimMessage{Message: m})
}

// slimGrepResult mirrors GrepResult with slimmed matches (same field order and tags).
type slimGrepResult struct {
	Matches   []slimMessage `json:"matches"`
	Scanned   int           `json:"scanned"`
	Truncated bool          `json:"truncated"`
	Hint      string        `json:"hint,omitempty"`
}

func (s *Server) writeGrep(w http.ResponseWriter, r *http.Request, g GrepResult) {
	if wantRaw(r) {
		if err := s.be.Store().AttachRaw(r.Context(), g.Matches); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, g)
		return
	}
	writeJSON(w, slimGrepResult{Matches: slimMessages(g.Matches), Scanned: g.Scanned, Truncated: g.Truncated, Hint: g.Hint})
}
