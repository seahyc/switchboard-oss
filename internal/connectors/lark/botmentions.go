package lark

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// A bot's message that says "@Full Name" as plain text notifies nobody. Before
// a send, each such name that is exactly one member of the group becomes a
// real mention tag. Anything else (an unknown or ambiguous name, an email, a
// code span, a tag already written) is left as it was.

const (
	memberCacheFor  = 10 * time.Minute
	memberPages     = 20 // of 100: a larger group's later members stay plain text
	memberFetchTime = 5 * time.Second
)

type chatMember struct{ id, name string }

type memberList struct {
	members []chatMember
	at      time.Time
}

// withMentions is text with the names of the group's members as real mentions.
// When the member list cannot be read the text is returned unchanged: a
// missing tag must not stop a reply.
func (c *Connector) withMentions(ctx context.Context, rawChatID, text string) string {
	if !strings.Contains(text, "@") || !strings.HasPrefix(rawChatID, "oc_") {
		return text
	}
	members, err := c.groupMembers(ctx, rawChatID)
	if err != nil {
		c.log.Warn("lark bot send: group members unknown, names stay plain text", "chat", rawChatID, "err", err)
		return text
	}
	return tagMembers(text, members)
}

func (c *Connector) groupMembers(ctx context.Context, rawChatID string) ([]chatMember, error) {
	c.membersMu.Lock()
	cached, ok := c.members[rawChatID]
	c.membersMu.Unlock()
	if ok && time.Since(cached.at) < memberCacheFor {
		return cached.members, nil
	}
	ctx, cancel := context.WithTimeout(ctx, memberFetchTime)
	defer cancel()
	var out []chatMember
	token := ""
	for page := 0; page < memberPages; page++ {
		b := larkim.NewGetChatMembersReqBuilder().ChatId(rawChatID).MemberIdType("open_id").PageSize(100)
		if token != "" {
			b = b.PageToken(token)
		}
		resp, err := c.client.Im.ChatMembers.Get(ctx, b.Build())
		if err != nil {
			return nil, fmt.Errorf("lark chat members: %w", err)
		}
		if !resp.Success() {
			return nil, fmt.Errorf("lark chat members: %w", &larkRefused{resp.Code, resp.Msg})
		}
		for _, m := range resp.Data.Items {
			if id, name := deref(m.MemberId), strings.Join(strings.Fields(deref(m.Name)), " "); id != "" && name != "" {
				out = append(out, chatMember{id, name})
			}
		}
		token = deref(resp.Data.PageToken)
		if resp.Data.HasMore == nil || !*resp.Data.HasMore || token == "" {
			break
		}
	}
	c.membersMu.Lock()
	if c.members == nil {
		c.members = map[string]memberList{}
	}
	c.members[rawChatID] = memberList{out, time.Now()}
	c.membersMu.Unlock()
	return out, nil
}

// untouched: code blocks, code spans, mention tags and links.
var untouched = regexp.MustCompile("(?s)```.*?(?:```|$)|`[^`\n]*`|<at\\b[^>]*>.*?</at>|\\]\\([^)\\s]*\\)|https?://\\S+")

// tagMembers replaces "@Full Name", "@[Full Name]" and "@{Full Name}" with a
// mention tag where the name is exactly one member's (case aside).
func tagMembers(text string, members []chatMember) string {
	ids := map[string][]string{}
	names := map[string]string{}
	for _, m := range members {
		key := strings.ToLower(m.name)
		ids[key] = append(ids[key], m.id)
		names[key] = m.name
	}
	keys := make([]string, 0, len(ids))
	for k := range ids {
		keys = append(keys, k)
	}
	// The longest name first: "Ann Lee Tan" is not "Ann Lee".
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) > len(keys[j])
		}
		return keys[i] < keys[j]
	})
	if len(keys) == 0 {
		return text
	}
	var b strings.Builder
	last := 0
	for _, span := range untouched.FindAllStringIndex(text, -1) {
		b.WriteString(tagPlain(text[last:span[0]], keys, ids, names))
		b.WriteString(text[span[0]:span[1]])
		last = span[1]
	}
	b.WriteString(tagPlain(text[last:], keys, ids, names))
	return b.String()
}

func tagPlain(text string, keys []string, ids map[string][]string, names map[string]string) string {
	var b strings.Builder
	for i := 0; i < len(text); {
		if text[i] != '@' || !mentionMayStart(text[:i]) {
			b.WriteByte(text[i])
			i++
			continue
		}
		key, n := memberAt(text[i+1:], keys)
		if n == 0 || len(ids[key]) != 1 {
			b.WriteByte('@')
			i++
			continue
		}
		fmt.Fprintf(&b, `<at user_id="%s">%s</at>`, ids[key][0], tagText(names[key]))
		i += 1 + n
	}
	return b.String()
}

// mentionMayStart: the @ does not continue a word, as it does in an email.
func mentionMayStart(before string) bool {
	r, _ := utf8.DecodeLastRuneInString(before)
	return before == "" || !(r < utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsDigit(r)) || strings.ContainsRune("._-+/@", r))
}

// memberAt is the member's name rest starts with, and how many bytes it takes.
func memberAt(rest string, keys []string) (string, int) {
	for open, end := range map[string]string{"[": "]", "{": "}"} {
		if strings.HasPrefix(rest, open) {
			to := strings.Index(rest, end)
			if to < 0 {
				return "", 0
			}
			want := strings.ToLower(strings.Join(strings.Fields(rest[1:to]), " "))
			for _, k := range keys {
				if k == want {
					return k, to + 1
				}
			}
			return "", 0
		}
	}
	for _, k := range keys {
		if n := foldPrefix(rest, k); n > 0 && nameEnds(rest[n:]) {
			return k, n
		}
	}
	return "", 0
}

// foldPrefix is how many bytes of s spell the lower-case name, or 0.
func foldPrefix(s, name string) int {
	n := 0
	for _, want := range name {
		r, size := utf8.DecodeRuneInString(s[n:])
		if size == 0 || unicode.ToLower(r) != want {
			return 0
		}
		n += size
	}
	return n
}

// nameEnds: what follows is not more of the same word.
func nameEnds(rest string) bool {
	r, size := utf8.DecodeRuneInString(rest)
	return size == 0 || r != '_' && !(r < utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsDigit(r)))
}

func tagText(name string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(name)
}
