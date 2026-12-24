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
// someone just triggered, a card number, an NRIC/FIN, a credential someone was
// sent (a bot token from BotFather, an API key, a private key). Responses to the read
// credential have those replaced inside every JSON string; the administrator
// credential sees the archive unchanged.
//
// It bounds what a reader can relay; it is not a confidentiality boundary.
// query-sql, grep and search still match on the stored text, so a determined
// reader can infer a redacted value from which queries match.

const (
	redactedCode   = "[redacted code]"
	redactedID     = "[redacted id]"
	redactedCard   = "[redacted card]"
	redactedSecret = "[redacted secret]"
)

var (
	// jsonString matches one JSON string literal, escapes included.
	jsonString = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

	// otpContext marks a string as carrying a one-time code.
	otpContext = regexp.MustCompile(`(?i)\b(?:otp|one[- ]?time|verification (?:code|pin|number)|to verify|passcode|pass code|security code|log[- ]?in code|sign[- ]?in code|auth(?:entication|ori[sz]ation)? code|confirmation code|access code|code is|your code|tac|2fa|mfa)\b|验证码|驗證碼|認証コード|인증번호|\bkode\b|\bcódigo\b`)
	// otpDigits are the codes themselves: 4 to 8 digits, or two groups of 3.
	otpDigits = regexp.MustCompile(`\b(?:\d{4,8}|\d{3}[- ]\d{3})\b`)
	// otpNear is a word that makes digits near it a code ("G-482913 is your
	// Google code", "Your WhatsApp code: 123-456", "PIN 4821"): within
	// otpReach characters of the digits, not anywhere in a long text.
	otpNear  = regexp.MustCompile(`(?i)\b(?:codes?|pin|otp|verif\w*|passcode|2fa|mfa|tac|kode|kod|código|code:)\b|验证码|驗證碼|認証コード|인증번호`)
	otpReach = 40

	// secrets are credentials in a message: a Telegram bot token, GitHub,
	// GitLab, Slack, AWS, Google, OpenAI/Anthropic keys, JWTs and PEM
	// private keys.
	secrets = regexp.MustCompile(`\b\d{6,12}:[A-Za-z0-9_-]{35}\b|` +
		`\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,}|glpat-[A-Za-z0-9_-]{20,}|xox[abprs]-[A-Za-z0-9-]{10,}|` +
		`AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}|sk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,})\b|` +
		`\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}|` +
		`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)`)

	// key44 is 44 base64 characters. Padded, they are a 256-bit key, such as a
	// WireGuard key. Unpadded they are 33 bytes: a Vault unseal or recovery key
	// share, but also the length of a Google document id, so those count only
	// in text that keyShares matches. See replaceKeys.
	key44     = regexp.MustCompile(`[A-Za-z0-9+/]{43}[A-Za-z0-9+/=]`)
	keyShares = regexp.MustCompile(`(?i)(?:unseal|recovery)[ _-]?keys?|key[ _-]?shares?|shamir`)

	// nric is a Singapore NRIC or FIN.
	nric = regexp.MustCompile(`\b[STFGMstfgm]\d{7}[A-Za-z]\b`)

	// cardCandidate is 15 or 16 digits, optionally in groups of 4.
	cardCandidate = regexp.MustCompile(`\b(?:\d{4}[ -]?){3}\d{3,4}\b`)
)

// projectName is a number that names something ("Project 1965"), not a code.
var projectName = regexp.MustCompile(`(?i)\bproject[ -]$`)

// isName reports whether the digits at s[start:] are a project's name.
func isName(s string, start int) bool {
	from := max(0, start-len("project "))
	return projectName.MatchString(s[from:start])
}

// ownConfigPath reports whether a scoped request reads or writes the caller's
// own watchers and models, or its own context. Those are written by the
// subscriber (or its owner), not message text, and a client reads them to
// edit them: redacting them would write the redaction back, as happened to a
// watcher whose "Project 1965" came back as "Project [redacted code]".
// Outcomes, dry runs, audit rows and the DLQ carry events and stay redacted.
func ownConfigPath(r *http.Request) bool {
	p := r.URL.Path
	if p == "/watchers" || p == "/models" || p == "/subscribers/me/context" {
		return true
	}
	for _, k := range []string{"/watchers/", "/models/"} {
		rest, ok := strings.CutPrefix(p, k)
		if !ok {
			continue
		}
		name, tail, _ := strings.Cut(rest, "/")
		return name != "" && name != "dry-run" && (tail == "" || tail == "versions" || tail == "rollback")
	}
	return false
}

// RedactText applies the read-credential redaction to one text.
func RedactText(s string) string {
	s = secrets.ReplaceAllString(s, redactedSecret)
	s = replaceKeys(s)
	if otpContext.MatchString(s) {
		s = replaceCodes(s)
	} else {
		s = replaceNearCodes(s)
	}
	s = nric.ReplaceAllString(s, redactedID)
	return replaceCards(s)
}

// replaceKeys redacts each key44 match that stands on its own. One that
// runs on is part of something longer: an encoded file, a link, or an email's
// Message-ID ("...=@mail.example.com"), which readers look messages up by.
func replaceKeys(s string) string {
	runsOn := func(b byte) bool {
		return b == '+' || b == '/' || b == '=' || b == '-' || b == '_' || b == '@' ||
			b >= '0' && b <= '9' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z'
	}
	var b strings.Builder
	last := 0
	shares := keyShares.MatchString(s)
	for _, m := range key44.FindAllStringIndex(s, -1) {
		if s[m[1]-1] != '=' && !shares {
			continue
		}
		if m[0] > 0 && runsOn(s[m[0]-1]) || m[1] < len(s) && runsOn(s[m[1]]) {
			continue
		}
		b.WriteString(s[last:m[0]])
		b.WriteString(redactedSecret)
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// replaceCodes redacts every run of code-like digits that is not a
// project's name.
func replaceCodes(s string) string {
	locs := otpDigits.FindAllStringIndex(s, -1)
	var b strings.Builder
	last := 0
	for _, l := range locs {
		if isName(s, l[0]) {
			continue
		}
		b.WriteString(s[last:l[0]])
		b.WriteString(redactedCode)
		last = l[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// replaceNearCodes redacts digits with a code word within otpReach
// characters of them, unless they are a project's name.
func replaceNearCodes(s string) string {
	words := otpNear.FindAllStringIndex(s, -1)
	if words == nil {
		return s
	}
	locs := otpDigits.FindAllStringIndex(s, -1)
	var b strings.Builder
	last := 0
	for _, l := range locs {
		near := false
		if isName(s, l[0]) {
			continue
		}
		for _, w := range words {
			if w[0] < l[1]+otpReach && w[1] > l[0]-otpReach {
				near = true
				break
			}
		}
		if !near {
			continue
		}
		b.WriteString(s[last:l[0]])
		b.WriteString(redactedCode)
		last = l[1]
	}
	b.WriteString(s[last:])
	return b.String()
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
