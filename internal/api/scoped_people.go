package api

import (
	"context"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// scopeCards limits person cards to what a scoped subscriber may learn: a
// person appears only when an in-scope message is from them or mentions them,
// and the card keeps only that evidence. Identities with no in-scope message,
// and the contact details that came from them, are removed; recent chats are
// limited to chats in scope. A directory card (an organisation's directory,
// Source "lark") is kept when the scope holds an account of that platform with
// no chat filter.
func scopeCards(ctx context.Context, st *store.Store, cards []PersonCard, scope *store.Scope) ([]PersonCard, error) {
	out := make([]PersonCard, 0, len(cards))
	for _, c := range cards {
		if c.Source != "" && c.Source != "graph" {
			if scope.HasPlatformAccount(c.Source) {
				out = append(out, c)
			}
			continue
		}
		var kept []CardIdentity
		for _, id := range c.Identities {
			ok, err := st.SenderInScope(ctx, store.SenderRef{Platform: id.Platform, SenderID: id.UserID}, scope)
			if err != nil {
				return nil, err
			}
			if ok {
				kept = append(kept, id)
			}
		}
		if len(kept) == 0 {
			continue
		}
		c.Identities = kept
		c.Platforms, c.Emails, c.Handles, c.OpenIDs, c.Phones = nil, nil, nil, nil, nil
		seen := map[string]bool{}
		add := func(list *[]string, v string) {
			if v != "" && !seen[v] {
				seen[v] = true
				*list = append(*list, v)
			}
		}
		for _, id := range kept {
			add(&c.Platforms, id.Platform)
			add(&c.Handles, id.Handle)
			switch {
			case strings.Contains(id.UserID, "@") && !strings.Contains(id.UserID, "@s.whatsapp.net") && !strings.Contains(id.UserID, "@lid"):
				add(&c.Emails, strings.ToLower(id.UserID))
			case strings.HasPrefix(id.UserID, "ou_"):
				add(&c.OpenIDs, id.UserID)
			}
		}
		var chats []ChatRef
		for _, rc := range c.RecentChats {
			ok, err := st.ChatInScope(ctx, rc.ChatID, scope)
			if err != nil {
				return nil, err
			}
			if ok {
				chats = append(chats, rc)
			}
		}
		c.RecentChats = chats
		c.MemberIDs = nil
		out = append(out, c)
	}
	return out, nil
}
