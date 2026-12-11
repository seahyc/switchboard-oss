package gbrainfeed

import (
	"fmt"
	"math/rand"
	"testing"
)

// checkIndexes asserts every index entry points at a live canonical.
func checkIndexes(t *testing.T, r *Resolver) {
	t.Helper()
	for ik, c := range r.idToCanon {
		if r.canon[c] == nil {
			t.Fatalf("idToCanon[%s] -> %s, which is not a live canonical", ik, c)
		}
	}
	for s, c := range r.sigIndex {
		if r.canon[c] == nil {
			t.Fatalf("sigIndex[%s] -> %s, which is not a live canonical", s, c)
		}
	}
}

// Two phone spellings ("+65…" and "65…") are different signals but slug to the
// same canonical id. The second must join the existing canonical, not replace it;
// replacing it orphaned the first identity's index entry, and the next merge
// that absorbed the canonical left it pointing at nothing (nil panic in Observe).
func TestResolverSlugCollisionKeepsMembers(t *testing.T) {
	r := NewResolver()
	r.Observe(waID("wa1", "Dana", "+6580002222", ""))
	r.Observe(identity{Platform: "telegram", UserID: "tg1", Names: NameSet{Display: "Dana"}, Phone: "6580002222"})
	checkIndexes(t, r)
	cd := r.canon["canon-phone-6580002222"]
	if cd == nil || len(cd.members) != 2 {
		t.Fatalf("want both identities on canon-phone-6580002222, got %+v", cd)
	}
	// Absorb it into an email canonical, then observe the first identity again.
	r.Observe(identity{Platform: "gmail", UserID: "dana@example.com", Names: NameSet{Display: "Dana"}, Email: "dana@example.com"})
	r.ForceMerge("canon-phone-6580002222", "canon-email-dana-example-com")
	checkIndexes(t, r)
	r.Observe(waID("wa1", "Dana", "+6580002222", "")) // panicked before the fix
	checkIndexes(t, r)
}

// Random observe/merge sequences never leave an index pointing at a dead canonical.
func TestResolverIndexesStayLive(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		r := NewResolver()
		phones := []string{"+6580000001", "6580000001", "+6580000002", ""}
		emails := []string{"a@example.com", "b@example.com", ""}
		plats := []string{"whatsapp", "telegram", "instagram"}
		for i := 0; i < 40; i++ {
			if rng.Intn(5) == 0 {
				all := r.AllCanonicals()
				if len(all) >= 2 {
					a, b := all[rng.Intn(len(all))].ID, all[rng.Intn(len(all))].ID
					r.ForceMerge(a, b)
				}
			} else {
				p := plats[rng.Intn(len(plats))]
				r.Observe(identity{
					Platform: p, UserID: fmt.Sprintf("u%d", rng.Intn(6)),
					Names: NameSet{Display: "Pat"},
					Phone: normalizePhone(phones[rng.Intn(len(phones))]),
					Email: emails[rng.Intn(len(emails))],
				})
			}
			checkIndexes(t, r)
		}
	}
}
