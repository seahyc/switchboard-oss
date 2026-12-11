package watch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/itchyny/gojq"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// ClassFailed is the class of an event a class rule could not be run on: no
// class has this name (it is not a valid one), so it re-opens nothing. A
// failing rule never lets an event fall through to a later, shared class.
const ClassFailed = "!"

type classRule struct {
	name      string
	platforms map[string]bool
	match     *gojq.Code
}

// CompileClasses checks the data classes' match expressions and returns the
// store's classifier for them and the platforms they cover. An event's class
// is the first whose platforms include the event's and whose match is true on
// its watcher view (ViewOf, as if seen live through the account it was stored
// under).
func CompileClasses(classes []store.DataClass) (store.ClassifyFunc, []string, error) {
	rules := make([]classRule, 0, len(classes))
	all := map[string]bool{}
	for _, c := range classes {
		code, err := CompileJQ(c.Match)
		if err != nil {
			return nil, nil, fmt.Errorf("class %q: match: %w", c.Name, err)
		}
		r := classRule{name: c.Name, platforms: map[string]bool{}, match: code}
		for _, p := range c.Platforms {
			r.platforms[p], all[p] = true, true
		}
		rules = append(rules, r)
	}
	platforms := make([]string, 0, len(all))
	for p := range all {
		platforms = append(platforms, p)
	}
	fn := func(m event.Message) string {
		var view map[string]any
		for _, r := range rules {
			if !r.platforms[m.Platform] {
				continue
			}
			if view == nil {
				view = ViewOf(store.FeedEntry{ID: m.ID, AccountID: m.AccountID, ChatID: m.ChatID, First: true, Event: m}, m.TS.Add(time.Minute))
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			v, err := runConfirmed(ctx, r.match, view)
			cancel()
			if err != nil && !errors.Is(err, errNoOutput) {
				return ClassFailed
			}
			if err == nil && truthy(v) {
				return r.name
			}
		}
		return ""
	}
	return fn, platforms, nil
}
