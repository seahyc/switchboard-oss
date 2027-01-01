package sms

import (
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/dlclark/regexp2"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

// One-time code detection.
//
// The code in a text is blanked before anything is stored or logged, so this errs towards "yes":
// a code word plus a number that is not clearly something else (an amount, a card ending, a date,
// a phone number, a reference) counts as a code. The rules are the ones OpenEnvelope uses for
// texts sent to it, which is why they lean on lookarounds that Go's own regexp does not have.

const currency = `sgd|usd|eur|gbp|aud|myr|jpy|cny|hkd|thb|inr|nzd|chf|cad|idr|rm|rp`

func re(pattern string) *regexp2.Regexp {
	return compile(pattern, regexp2.ECMAScript|regexp2.IgnoreCase)
}
func reCase(pattern string) *regexp2.Regexp { return compile(pattern, regexp2.ECMAScript) }

// compile gives \b its plain meaning, the edge of a run of a-z, 0-9 and _. The library's own also counts
// letters such as 码, so a code right after one ("验证码OTP482913") would be missed.
func compile(pattern string, opts regexp2.RegexOptions) *regexp2.Regexp {
	r := regexp2.MustCompile(strings.ReplaceAll(pattern, `\b`, `(?:(?<=\w)(?!\w)|(?<!\w)(?=\w))`), opts)
	r.MatchTimeout = 2 * time.Second
	return r
}

var (
	// strongWords only show up around one-time codes or sign-in checks.
	strongWords = re(strings.Join([]string{
		`\b(?:otp|o\.t\.p\.?|passcode|pass\s?code|2fa|tac|sms\s?code)\b`,
		`\bone[-\s]?time\s+(?:pass(?:word|code)?|pin|code|key)\b`,
		`\btwo[-\s]?factor\b`,
		`\b(?:verif(?:y|ying|ied|ication)|authenticat\w*|log[-\s]?in|sign[-\s]?in)\b`,
		`\b(?:security|secure|access|activation|confirmation|authori[sz]ation|reset)\s+(?:code|pin|number|token)\b`,
		`验证码|驗證碼|校验码|动态密码|動態密碼`,
		`\bkode?\s+(?:otp|tac|verifikasi|keamanan|masuk|akses|pengesahan|keselamatan)\b`,
		`\buse\s+\d{3}[\s-]?\d{3}\s+(?:to|as|for)\b`,
		`(?<![a-z])m[ãa]\s+(?:x[áa]c|otp|b[ảa]o\s+m[ậa]t|[đd][ăa]ng\s+nh[ậa]p)`, // Vietnamese
	}, "|"))

	// weakWords mean a one-time code unless a harmless qualifier comes first.
	weakWords         = re(`\b(?:codes?|pin|password|token|kode(?!\s+(?:promo|pos|booking|voucher|referral|bank|unik)))\b`)
	harmlessQualifier = re(`\b(?:promo(?:tion(?:al)?)?|postal|post|zip|qr|ref(?:erence)?|country|area|mcc|bank|swift|branch|sort|booking|order|voucher|coupon|discount|redemption|tracking|referral|gift|product|item|error|invite|airport)\s+$`)

	codeIsYour      = re(`(?<![\w.,:/$-])(?<!\b(?:sgd|usd|eur|gbp|myr|idr|rm|rp)\s{1,3})(?:[A-Za-z]{1,3}-)?\d{4,8}\s+is\s+(?:your|the)\b`)
	mixedCodeAfter  = re(`\b(?:otp|code|pin|passcode|password|token)\b\s*(?:is|:|=|-)?\s*(?=[A-Za-z0-9]*\d)(?=[A-Za-z0-9]*[A-Za-z])[A-Za-z0-9]{4,10}\b`)
	letterCodeAfter = reCase(`\b(?:[Oo][Tt][Pp]|[Cc][Oo][Dd][Ee]|[Pp][Ii][Nn]|[Pp]asscode|[Pp]assword)\b\s*(?:is|:|=)\s*[A-Z]{4,16}\b`)
	letterCodeAtEnd = reCase(`\b(?:[Oo][Tt][Pp]|[Cc][Oo][Dd][Ee]|[Pp][Ii][Nn]|[Pp]asscode|[Pp]assword)\s+` +
		`(?!(?:CODE|NUMBER|ONLY|ANYONE|OTHERS|NOW|HERE|BELOW|AGAIN|PASSWORD|PASSCODE|TODAY|SAFE|SECRET|PRIVATE)\b)[A-Z]{4,16}(?=\s*(?:[.,;!)\n]|$))`)
	bareCode    = re(`^\W*(?:[A-Za-z]{1,3}-)?\d(?:[\s._-]?\d){3,7}\W*$`)
	digitsAfter = re(`\b(?:otp|codes?|kode|pin|passcode|password|tac)\b\s*(?:is|are|:|=|-|#)*\s*\d(?:[\s._-]?\d){2,}`)
	gluedCode   = re(`\b(?:otp|tac|code|pin)\d{3,10}\b`)
	numberToken = re(`(?<![\w.,/$-])(?<!\d:)((?:[A-Za-z]{1,3}-)?\d{4,10}|\d{3}[\s_-]\d{3}|\d(?:[\s._-]\d){3,}|\d{2}(?:[._-]\d{2}){2})(?![\w]|[.,:/-]\d)`)

	amountBefore  = re(`(?:` + currency + `|s\$|us\$|\$)\s*$`)
	amountAfter   = re(`^\s*(?:` + currency + `)\b`)
	accountBefore = re(`(?:ending(?:\s+(?:in|with))?|card(?:\s+(?:no\.?|number))?|a\/c(?:\s+no\.?)?|acct(?:\s+no\.?)?|acc(?:\s+no\.?)?|account(?:\s+(?:no\.?|number))?|[x*•]{2,})[\s:#-]*$`)
	refBefore     = re(`(?:ref(?:erence)?|txn|transaction|trace)(?:\s*(?:no\.?|number|id|code|#))?[\s:#-]*$`)
	monthBefore   = re(`(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.?,?\s*$`)
	phoneBefore   = re(`(?:\d{3,}[\s-]|(?:call|tel|hotline|contact|dial|\+65|\(65\))[\s:.]*)$`)
	phoneAfter    = re(`^[\s-]\d{3,}`)

	link = re(`\b(?:[a-z][a-z0-9+.-]{0,20}:\/\/|www\.)[^\s<>"']+|\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}(?::\d+)?[/?#][^\s<>"']+`)
	// linkWords stand around a link that signs someone in or confirms something, on top of the code words.
	linkWords = re(`\b(?:continue|confirm\w*|activat\w*|reset|password|unlock|magic\s+link|one[-\s]?time)\b`)

	// tokens finds every group of digits in a text with a code. What matches "keep" stays: small or
	// exact sums of money, clock times and how long the code lasts.
	tokens = re(`(?<keep>` + keep + `)|` + digitsOrMixed)
)

const (
	money = `(?:` + currency + `|s\$|us\$|\$)`
	sum   = `(?:\d{1,3}(?:,\d{3})*|\d+)\.\d{2}|\d{1,3}(?:,\d{3})+|\d{1,3}`
	keep  = `(?<![a-z])` + money + `\s*(?:` + sum + `)(?![\w-]|[.,]\d)|(?<![\w.,-])(?:` + sum + `)\s*(?:` + currency + `)\b` +
		`|(?<!\w)\d{1,2}:\d{2}(?![\w:])|(?<!\w)\d{1,2}\s*(?:s|secs?|seconds?|mins?|minutes?|hrs?|hours?|days?|am|pm)\b|\b2fa\b`
	digitsOrMixed = `(?<![a-z0-9])(?:\d+(?:[\s._:/-]{1,2}\d+)+|(?=[a-z-]*\d)[a-z0-9]+(?:-[a-z0-9]+)*)(?![a-z0-9])`
)

// CodeBlank stands where a one-time code was.
const CodeBlank = "[code]"

// unreadable replaces a text whose check for codes did not finish. It never happens with a real text.
const unreadable = "[a text that could not be checked for codes]"

var (
	invisible   = regexp.MustCompile("[\u00ad\u200b-\u200f\u2060-\u2064\ufeff]")
	lineBreaks  = strings.NewReplacer("\u2028", "\n", "\u2029", "\n")
	trailing    = regexp.MustCompile(`[A-Z]{4,16}$`)
	scheme      = regexp.MustCompile(`(?i)^[a-z][a-z0-9+.-]*://`)
	afterLink   = regexp.MustCompile(`[/.,;!?)]+$`)
	notWordChar = regexp.MustCompile(`(?i)[^a-z0-9]`)
	phoneNumber = regexp.MustCompile(`^[\d\s+()-]*$`)
)

// Blanked is a text as it may be stored.
type Blanked struct {
	Text string
	// Blanked: there was a code or a sign-in link. Code: there was a code.
	Blanked, Code bool
}

// matcher runs the patterns and remembers a check that timed out, so that such a text is refused as a whole.
type matcher struct{ err error }

func (m *matcher) is(r *regexp2.Regexp, s string) bool {
	ok, err := r.MatchString(s)
	if err != nil {
		m.err = err
	}
	return ok
}

// each calls f with every match and up to `width` characters before and after it, until f returns true.
func (m *matcher) each(r *regexp2.Regexp, s string, width int, f func(token, before, after string) bool) bool {
	all := []rune(s)
	at, err := r.FindStringMatch(s)
	for ; err == nil && at != nil; at, err = r.FindNextMatch(at) {
		end := at.Index + at.Length
		if f(at.String(), string(all[max(0, at.Index-width):at.Index]), string(all[end:min(len(all), end+12)])) {
			return true
		}
	}
	if err != nil {
		m.err = err
	}
	return false
}

func (m *matcher) replace(r *regexp2.Regexp, s string, f func(regexp2.Match) string) string {
	out, err := r.ReplaceFunc(s, f, -1, -1)
	if err != nil {
		m.err = err
	}
	return out
}

func (m *matcher) hasCodeWord(s string) bool {
	return m.is(strongWords, s) || m.each(weakWords, s, 24, func(_, before, _ string) bool { return !m.is(harmlessQualifier, before) })
}

// hasFreeNumber: a number that is not an amount, card ending, date, phone number or reference.
func (m *matcher) hasFreeNumber(s string) bool {
	return m.each(numberToken, s, 28, func(token, before, after string) bool {
		if m.is(amountBefore, before) || m.is(amountAfter, after) || m.is(accountBefore, before) || m.is(refBefore, before) ||
			m.is(phoneBefore, before) || m.is(phoneAfter, after) {
			return false
		}
		year := len(token) == 4 && (strings.HasPrefix(token, "19") || strings.HasPrefix(token, "20"))
		return !(year && m.is(monthBefore, before))
	})
}

func (m *matcher) hasCode(raw string) bool {
	s := unaccented(plain(raw))
	if m.is(bareCode, s) || m.is(codeIsYour, s) || m.is(gluedCode, s) {
		return true
	}
	return m.hasCodeWord(s) && (m.hasFreeNumber(s) || m.is(mixedCodeAfter, s) || m.is(digitsAfter, s) ||
		m.is(letterCodeAfter, s) || m.is(letterCodeAtEnd, s))
}

// plain undoes lookalike forms: full-width digits and letters, split accents, invisible characters.
func plain(s string) string {
	return lineBreaks.Replace(invisible.ReplaceAllString(norm.NFKC.String(s), ""))
}

// unaccented drops accents, so an added one ("codé") does not hide a code word.
func unaccented(s string) string {
	out, _, err := transform.String(transform.Chain(norm.NFD, runes.Remove(runes.In(unicode.M)), norm.NFC), s)
	if err != nil {
		return s
	}
	return out
}

// hostOnly cuts a link to its site: any link can sign someone in, whatever the words around it. One
// that is no more than a site's name stays.
func hostOnly(l string) string {
	host, rest := scheme.ReplaceAllString(l, ""), ""
	if i := strings.IndexAny(host, "/?#"); i >= 0 {
		host, rest = host[:i], host[i:]
	}
	if !strings.Contains(host, "@") && afterLink.ReplaceAllString(rest, "") == "" {
		return l
	}
	return host[strings.LastIndex(host, "@")+1:] + "/[link]"
}

// BlankCodes returns the text as it may be stored. With a code in it, everything holding three or more
// digits goes, not only the likeliest: losing a card ending or a reference costs little.
func BlankCodes(raw string) Blanked {
	m := &matcher{}
	out := m.blank(raw)
	if m.err != nil {
		return Blanked{Text: unreadable, Blanked: true, Code: true}
	}
	return out
}

func (m *matcher) blank(raw string) Blanked {
	code, s := m.hasCode(raw), plain(raw)
	signIn := m.is(link, s) && (code || m.is(strongWords, s) || m.is(linkWords, s))
	// Links first, so digits in them are not taken for the code and left in half a link.
	cut := m.replace(link, s, func(l regexp2.Match) string { return hostOnly(l.String()) })
	if !code && !signIn {
		if cut == s {
			cut = raw
		}
		return Blanked{Text: cut}
	}
	if code {
		cut = unaccented(cut)
		for _, r := range []*regexp2.Regexp{letterCodeAfter, letterCodeAtEnd} {
			cut = m.replace(r, cut, func(l regexp2.Match) string { return trailing.ReplaceAllString(l.String(), CodeBlank) })
		}
		cut = m.replace(tokens, cut, func(t regexp2.Match) string {
			if g := t.GroupByName("keep"); g != nil && len(g.Captures) > 0 || len(notWordChar.ReplaceAllString(t.String(), "")) < 3 {
				return t.String()
			}
			return CodeBlank
		})
	}
	return Blanked{Text: cut, Blanked: true, Code: code}
}

// blankSender: a sender's name can carry a code too ("OTP 482913"). A phone number or short number stays.
func blankSender(s string) string {
	if phoneNumber.MatchString(s) {
		return s
	}
	return BlankCodes(s).Text
}
