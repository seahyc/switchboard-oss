package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
)

// Redaction for the read credential.
//
// Agents that hold the read token read untrusted message text all day, so a
// prompt injection can ask one to repeat what it reads. Some of what the
// archive holds is useful to an attacker on its own: a login or payment code
// someone just triggered, a card number, an NRIC/FIN. Responses to the read
// credential have those replaced inside every JSON string; the administrator
// credential sees the archive unchanged.
//
// It bounds what a reader can relay; it is not a confidentiality boundary.
// query-sql, grep and search still match on the stored text, so a determined
// reader can infer a redacted value from which queries match.

const (
	redactedCode = "[redacted code]"
	redactedID   = "[redacted id]"
	redactedCard = "[redacted card]"
)

var (
	// jsonString matches one JSON string literal, escapes included.
	jsonString = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

	// otpContext marks a string as carrying a one-time code.
	otpContext = regexp.MustCompile(`(?i)\b(?:otp|one[- ]?time|verification (?:code|pin|number)|to verify|passcode|pass code|security code|log[- ]?in code|sign[- ]?in code|auth(?:entication|ori[sz]ation)? code|confirmation code|access code|code is|your code|tac|2fa|mfa)\b|验证码|驗證碼|認証コード|인증번호|\bkode\b|\bcódigo\b`)
	// otpDigits are the codes themselves: 4 to 8 digits, or two groups of 3.
	otpDigits = regexp.MustCompile(`\b(?:\d{4,8}|\d{3}[- ]\d{3})\b`)

	// nric is a Singapore NRIC or FIN.
	nric = regexp.MustCompile(`\b[STFGMstfgm]\d{7}[A-Za-z]\b`)

	// cardCandidate is 15 or 16 digits, optionally in groups of 4.
	cardCandidate = regexp.MustCompile(`\b(?:\d{4}[ -]?){3}\d{3,4}\b`)
)

// RedactText applies the read-credential redaction to one text.
func RedactText(s string) string {
	if otpContext.MatchString(s) {
		s = otpDigits.ReplaceAllString(s, redactedCode)
	}
	s = nric.ReplaceAllString(s, redactedID)
	return replaceCards(s)
}

func replaceCards(s string) string {
	locs := cardCandidate.FindAllStringIndex(s, -1)
	if locs == nil {
		return s
	}
	var b strings.Builder
	last := 0
	for _, l := range locs {
		start, end := l[0], l[1]
		// An id, not a card: part of a longer token such as "telegram:-100…",
		// "…@s.whatsapp.net" or "om_…".
		if start > 0 && strings.ContainsRune(":_-@/#.", rune(s[start-1])) ||
			end < len(s) && strings.ContainsRune(":_-@/#.", rune(s[end])) {
			continue
		}
		digits := strings.NewReplacer(" ", "", "-", "").Replace(s[start:end])
		if (len(digits) != 15 && len(digits) != 16) || !luhn(digits) {
			continue
		}
		b.WriteString(s[last:start])
		b.WriteString(redactedCard)
		last = end
	}
	if last == 0 {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}

func luhn(digits string) bool {
	sum, double := 0, false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

// RedactJSON applies RedactText inside every string literal of a JSON
// document (or a stream of documents). Numbers, keys' structure and escapes
// are left as they are, so the result stays valid JSON.
func RedactJSON(b []byte) []byte {
	return jsonString.ReplaceAllFunc(b, func(lit []byte) []byte {
		var text string
		if json.Unmarshal(lit, &text) != nil {
			return lit
		}
		red := RedactText(text)
		if red == text {
			return lit
		}
		out, err := json.Marshal(red)
		if err != nil {
			return lit
		}
		return out
	})
}

// redactingWriter redacts a read-credential response. Most handlers write one
// JSON document; it is buffered and redacted whole. The event stream writes
// one document per Write and flushes, so each Write is redacted as it comes.
type redactingWriter struct {
	http.ResponseWriter
	stream bool
	buf    bytes.Buffer
}

func (w *redactingWriter) Write(p []byte) (int, error) {
	if w.stream {
		if _, err := w.ResponseWriter.Write(RedactJSON(p)); err != nil {
			return 0, err
		}
		return len(p), nil
	}
	return w.buf.Write(p)
}

func (w *redactingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *redactingWriter) finish() {
	if !w.stream && w.buf.Len() > 0 {
		_, _ = w.ResponseWriter.Write(RedactJSON(w.buf.Bytes()))
	}
}

// serveRedacted serves a read-credential request with its response redacted.
// Media bytes are passed through: they are not JSON.
func serveRedacted(w http.ResponseWriter, r *http.Request, next http.Handler) {
	if strings.HasPrefix(r.URL.Path, "/media/") && !strings.HasSuffix(r.URL.Path, "/meta") && !strings.HasSuffix(r.URL.Path, "/text") {
		next.ServeHTTP(w, r)
		return
	}
	rw := &redactingWriter{ResponseWriter: w, stream: r.URL.Path == "/events"}
	defer rw.finish()
	next.ServeHTTP(rw, r)
}

// redacted wraps a handler so its responses are redacted for a reader.
func redacted(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { serveRedacted(w, r, next) })
}
