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
