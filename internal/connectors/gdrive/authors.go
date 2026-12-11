package gdrive

import (
	"context"
	"errors"
	"regexp"
	"time"

	activityapi "google.golang.org/api/driveactivity/v2"
)

// Who wrote a comment.
//
// Drive gives a comment's author as a display name, which its owner chooses: anyone
// can call themselves anything. The Drive Activity API records each post with the
// Google account that made it (`people/<id>`, stable and set by Google from the
// signed-in account), on files the account owns and on files shared with it. So for
// every new post by someone else the connector asks the Activity API which account
// added it, matched by the post's own id (Activity's legacyCommentId is the comment
// or reply id the Drive API gives). A match is a verified sender: sender id
// `people/<id>`, and `author_verified` in the raw payload. A post written by the
// account itself is verified by Drive (`author.me`).
//
// Activity can lag a post by a few seconds, so a new post is held for up to
// VerifyWindow while the lookup is retried each tick. Past that it is stored with an
// unverified sender (`name:<display name>`) and looked up again for up to
// ReresolveFor (at most once a minute); a late match is sent as an edit carrying the
// verified sender, which replaces the placeholder in the store. Nothing is ever
// derived from a display name: an address that matches it on the sharing list is
// kept only as `author_email_guess` in the raw payload, never as the sender.

// CommentActivity is one post's record in the Activity API.
type CommentActivity struct {
	PostID string // the comment id, or the reply id for a reply
	Person string // "people/<id>"; empty when Google gives no known account (deleted, anonymous)
	Me     bool   // the account itself
}

// Defaults for the author lookup.
const (
	DefaultVerifyWindow = 30 * time.Second
	DefaultReresolveFor = 30 * time.Minute
	reresolveEvery      = time.Minute
	// lookupSlack reaches back before the oldest post looked up: Activity's
	// timestamp and the comment's createdTime differ by a little.
	lookupSlack = 2 * time.Minute
)

var errNoActivity = errors.New("gdrive: no Drive Activity client")

var personRE = regexp.MustCompile(`^people/[0-9]{1,32}$`)

// added reports whether an activity adds a post: a new comment or reply, or a new
// assignment (a comment that assigns, or a reply that does).
func added(d *activityapi.ActionDetail) bool {
	if d == nil || d.Comment == nil {
		return false
	}
	sub := ""
	switch {
	case d.Comment.Post != nil:
		sub = d.Comment.Post.Subtype
	case d.Comment.Assignment != nil:
		sub = d.Comment.Assignment.Subtype
	}
	return sub == "ADDED" || sub == "REPLY_ADDED"
}

// CommentAuthors lists who added each post on a file since `since` (all of
// history when zero), from the Drive Activity API.
func (a liveAPI) CommentAuthors(ctx context.Context, fileID string, since time.Time) ([]CommentActivity, error) {
	if a.act == nil {
		return nil, errNoActivity
	}
	filter := "detail.action_detail_case:COMMENT"
	if !since.IsZero() {
		filter += ` AND time >= "` + since.UTC().Format(time.RFC3339) + `"`
	}
	req := &activityapi.QueryDriveActivityRequest{ItemName: "items/" + fileID, Filter: filter, PageSize: 100}
	var out []CommentActivity
	err := a.act.Activity.Query(req).Pages(ctx, func(r *activityapi.QueryDriveActivityResponse) error {
		for _, act := range r.Activities {
			if !added(act.PrimaryActionDetail) || len(act.Actors) != 1 {
				continue
			}
			ca := CommentActivity{}
			if u := act.Actors[0].User; u != nil && u.KnownUser != nil {
				ca.Person, ca.Me = u.KnownUser.PersonName, u.KnownUser.IsCurrentUser
			}
			for _, t := range act.Targets {
				if t.FileComment != nil && t.FileComment.LegacyCommentId != "" {
					ca.PostID = t.FileComment.LegacyCommentId
					out = append(out, ca)
				}
			}
		}
		return nil
	})
	return out, err
}

// authorsByPost indexes activities by post id. A post two activities give to
// different accounts is ambiguous and left out.
func authorsByPost(acts []CommentActivity) map[string]CommentActivity {
	out := map[string]CommentActivity{}
	bad := map[string]bool{}
	for _, a := range acts {
		if a.PostID == "" || bad[a.PostID] {
			continue
		}
		if !personRE.MatchString(a.Person) {
			a.Person = ""
		}
		if old, ok := out[a.PostID]; ok && old.Person != a.Person {
			delete(out, a.PostID)
			bad[a.PostID] = true
			continue
		}
		out[a.PostID] = a
	}
	return out
}

// postID is the id the Activity API gives a post.
func (p post) postID(commentID string) string {
	if p.replyID != "" {
		return p.replyID
	}
	return commentID
}

// sender is who wrote a post, as the connector knows it.
type sender struct {
	ID         string // the verified account: the connected address for its own posts, else "people/<id>"
	Verified   bool
	EmailGuess string // the sharing-list address with the author's display name (a hint only)
}

// lookupAuthors asks the Activity API about posts not yet verified on a file and
// records the matches in fs.Authors. Errors are logged, never returned: the posts
// stay unverified and polling goes on.
func (c *Connector) lookupAuthors(ctx context.Context, acc *account, fileID string, keys map[string]post, ids map[string]string, oldest time.Time) {
	if len(keys) == 0 {
		return
	}
	since := time.Time{}
	if !oldest.IsZero() {
		since = oldest.Add(-lookupSlack)
	}
	acts, err := acc.api.CommentAuthors(ctx, fileID, since)
	if err != nil {
		c.mu.Lock()
		quiet := c.now().Sub(acc.lookupWarned) < 10*time.Minute
		if !quiet {
			acc.lookupWarned = c.now()
		}
		c.mu.Unlock()
		if !quiet {
			c.log.Warn("gdrive: author lookup failed (needs the drive.activity or drive.activity.readonly scope); posts stay unverified for now",
				"account", acc.addr, "file", fileID, "err", err)
		}
		return
	}
	found := authorsByPost(acts)
	c.mu.Lock()
	defer c.mu.Unlock()
	fs := c.state.account(acc.addr).Files[fileID]
	if fs == nil {
		return
	}
	for k := range keys {
		a, ok := found[ids[k]]
		if !ok || a.Person == "" {
			continue
		}
		if fs.Authors == nil {
			fs.Authors = map[string]string{}
		}
		fs.Authors[k] = a.Person
	}
}
