package store

import "testing"

func TestHiddenScopeExcludesOwnerOnlyAndFailsClosedUnbound(t *testing.T) {
	sc := Scope{Accounts: []string{"*"}}.Hidden(OwnerOnly{Accounts: []string{"openenvelope:*", "gmail:me@x"}, DMAccounts: []string{"*"}})
	if sc.Unrestricted() {
		t.Fatal("a scope with exclusions is not unrestricted")
	}
	if sc.AccountAllowed("openenvelope:me") || sc.AccountAllowed("gmail:me@x") || !sc.AccountAllowed("gmail:bot@x") {
		t.Fatal("owner-only accounts must be excluded, others kept")
	}
	// Unbound: whether a chat is a DM is unknown, so every chat through a DM-hidden account is out.
	if sc.Allows("telegram", "telegram:team", "telegram:me") {
		t.Fatal("an unbound scope must fail closed")
	}
	bound := sc.Bind(func(chat string) bool { return chat == "telegram:dm" })
	if !bound.Allows("telegram", "telegram:team", "telegram:me") || bound.Allows("telegram", "telegram:dm", "telegram:me") {
		t.Fatal("bound: groups in, DMs out")
	}
	if (&Scope{Accounts: []string{"*"}}).HasPlatformAccount("openenvelope") != true || sc.HasPlatformAccount("openenvelope") {
		t.Fatal("a platform hidden whole has no platform-wide view")
	}
}

func TestOwnerOnlyAudienceOpensOnlyItsGrant(t *testing.T) {
	o := OwnerOnly{
		Accounts:   []string{"openenvelope:*", "gmail:me@x", "wa:*"},
		DMAccounts: []string{"*"},
		Audiences: map[string]OwnerOnlyGrant{
			"spouse":    {Accounts: []string{"gmail:me@x"}},
			"emergency": {Accounts: []string{"wa:*"}, DMAccounts: []string{"*"}},
		},
	}
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	spouse, err := o.For([]string{"spouse"})
	if err != nil {
		t.Fatal(err)
	}
	sc := Scope{Accounts: []string{"*"}}.Hidden(spouse)
	if !sc.AccountAllowed("gmail:me@x") || sc.AccountAllowed("openenvelope:me") || sc.AccountAllowed("wa:1") {
		t.Fatal("spouse: the personal mailbox only")
	}
	if sc.Allows("telegram", "telegram:dm", "telegram:me") {
		t.Fatal("spouse: DMs stay hidden")
	}
	both, _ := o.For([]string{"spouse", "emergency"})
	sc = Scope{Accounts: []string{"*"}}.Hidden(both)
	if !sc.AccountAllowed("wa:1") || !sc.Allows("telegram", "telegram:dm", "telegram:me") || sc.AccountAllowed("openenvelope:me") {
		t.Fatal("emergency: chats and DMs open, location still hidden")
	}
	if _, err := o.For([]string{"nobody"}); err == nil {
		t.Fatal("an unknown audience must be refused")
	}
	none, _ := o.For(nil)
	if len(none.Accounts) != 3 || len(none.DMAccounts) != 1 {
		t.Fatal("no audience: the whole marking")
	}
}

func TestOwnerOnlyAudienceCannotWiden(t *testing.T) {
	for _, g := range []OwnerOnlyGrant{
		{Accounts: []string{"*"}},           // not written in accounts: would open everything
		{Accounts: []string{"gmail:other"}}, // not owner-only at all
		{DMAccounts: []string{"wa:*"}},      // dm_accounts is "*", not "wa:*"
		{},                                  // grants nothing
	} {
		o := OwnerOnly{Accounts: []string{"gmail:me@x"}, DMAccounts: []string{"*"}, Audiences: map[string]OwnerOnlyGrant{"a": g}}
		if o.Validate() == nil {
			t.Fatalf("grant %+v must be refused", g)
		}
	}
	o := OwnerOnly{Accounts: []string{"gmail:me@x"}, Audiences: map[string]OwnerOnlyGrant{"bad name!": {Accounts: []string{"gmail:me@x"}}}}
	if o.Validate() == nil {
		t.Fatal("a bad audience name must be refused")
	}
}
