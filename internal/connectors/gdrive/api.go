package gdrive

import (
	"context"
	"errors"
	"strings"
	"time"

	driveapi "google.golang.org/api/drive/v3"
	activityapi "google.golang.org/api/driveactivity/v2"
	"google.golang.org/api/googleapi"
)

// File is the part of a Drive file the connector uses.
type File struct {
	ID       string
	Name     string
	MimeType string
	Trashed  bool
	Modified time.Time
	// From the changes feed only: who last modified it (Me: the account
	// itself), and when and by whom it was shared with the account.
	LastModifier  Person
	SharedWithMe  time.Time
	SharingUser   Person
	OwnerAccounts []string
}

// Person is a Drive user as file metadata names them: Google gives the
// account's address, so it identifies them (unlike a comment's display name).
type Person struct {
	Name  string
	Email string
	Me    bool
}

// Change is one entry of the Drive changes feed.
type Change struct {
	FileID  string
	Time    time.Time
	Removed bool
	File    *File // nil when removed
}

// ChangesPage is one page of changes.list.
type ChangesPage struct {
	Changes       []Change
	NextPageToken string // more changes follow
	NewStartToken string // set on the last page: where the next poll starts
}

// Author is a comment or reply author as Drive returns it: a display name only
// (Drive gives no email or id for comment authors), and whether it is the caller.
type Author struct {
	DisplayName string
	Me          bool
}

// Reply is one reply in a comment thread.
type Reply struct {
	ID       string
	Author   Author
	Content  string
	Action   string // "resolve" or "reopen" for a status change
	Deleted  bool
	Created  time.Time
	Modified time.Time
}

// Comment is one comment thread: its first message and its replies.
type Comment struct {
	ID       string
	Author   Author
	Content  string
	Quoted   string // the file content the comment is anchored to
	Anchor   string
	Resolved bool
	Deleted  bool
	Created  time.Time
	Modified time.Time // changes with every reply, edit and status change
	Replies  []Reply
}

// Permission is one entry of a file's sharing list.
type Permission struct {
	Type        string
	Email       string
	DisplayName string
	Deleted     bool
}

// API is what the connector needs from Google Drive for one account.
type API interface {
	// Me returns the account's own email address.
	Me(ctx context.Context) (string, error)
	StartPageToken(ctx context.Context) (string, error)
	Changes(ctx context.Context, pageToken string) (ChangesPage, error)
	// RecentFiles lists files modified since `since`, newest first, at most `limit`.
	RecentFiles(ctx context.Context, since time.Time, limit int) ([]File, error)
	// Comments lists a file's threads (deleted ones included) changed since `since`;
	// a zero `since` lists them all.
	Comments(ctx context.Context, fileID string, since time.Time) ([]Comment, error)
	Permissions(ctx context.Context, fileID string) ([]Permission, error)
	// CommentAuthors lists, from the Drive Activity API, which account added each
	// post on a file since `since` (all history when zero). See authors.go.
	CommentAuthors(ctx context.Context, fileID string, since time.Time) ([]CommentActivity, error)
}

// watchedMIME is what the connector follows: files people comment on in Drive.
var watchedMIME = map[string]bool{
	"application/vnd.google-apps.document":     true,
	"application/vnd.google-apps.spreadsheet":  true,
	"application/vnd.google-apps.presentation": true,
	"application/vnd.google-apps.drawing":      true,
	"application/pdf":                          true,
}

// recentQuery is the files.list query for the first run's watch set.
func recentQuery(since time.Time) string {
	kinds := make([]string, 0, len(watchedMIME))
	for _, m := range sortedMIME() {
		kinds = append(kinds, "mimeType = '"+m+"'")
	}
	return "trashed = false and modifiedTime > '" + since.UTC().Format(time.RFC3339) + "' and (" + strings.Join(kinds, " or ") + ")"
}

func sortedMIME() []string {
	return []string{
		"application/pdf",
		"application/vnd.google-apps.document",
		"application/vnd.google-apps.drawing",
		"application/vnd.google-apps.presentation",
		"application/vnd.google-apps.spreadsheet",
	}
}

const (
	commentFields = "nextPageToken,comments(id,content,quotedFileContent(value),anchor,resolved,deleted,createdTime,modifiedTime," +
		"author(displayName,me),replies(id,content,action,deleted,createdTime,modifiedTime,author(displayName,me)))"
	changeFields = "nextPageToken,newStartPageToken,changes(fileId,time,removed,changeType,file(id,name,mimeType,trashed,modifiedTime,sharedWithMeTime,sharingUser(displayName,emailAddress,me),lastModifyingUser(displayName,emailAddress,me),owners(emailAddress)))"
)

// liveAPI is API over the Drive v3 and Drive Activity v2 clients.
type liveAPI struct {
	svc *driveapi.Service
	act *activityapi.Service
}

func (a liveAPI) Me(ctx context.Context) (string, error) {
	about, err := a.svc.About.Get().Fields("user(emailAddress)").Context(ctx).Do()
	if err != nil {
		return "", err
	}
	if about.User == nil || about.User.EmailAddress == "" {
		return "", errors.New("gdrive: about.get returned no email")
	}
	return strings.ToLower(about.User.EmailAddress), nil
}

func (a liveAPI) StartPageToken(ctx context.Context) (string, error) {
	t, err := a.svc.Changes.GetStartPageToken().SupportsAllDrives(true).Context(ctx).Do()
	if err != nil {
		return "", err
	}
	return t.StartPageToken, nil
}

func (a liveAPI) Changes(ctx context.Context, pageToken string) (ChangesPage, error) {
	r, err := a.svc.Changes.List(pageToken).PageSize(100).IncludeRemoved(true).
		IncludeItemsFromAllDrives(true).SupportsAllDrives(true).
		Fields(googleapi.Field(changeFields)).Context(ctx).Do()
	if err != nil {
		return ChangesPage{}, err
	}
	page := ChangesPage{NextPageToken: r.NextPageToken, NewStartToken: r.NewStartPageToken}
	for _, c := range r.Changes {
		if c.ChangeType != "" && c.ChangeType != "file" {
			continue // shared drive metadata
		}
		ch := Change{FileID: c.FileId, Time: parseTime(c.Time), Removed: c.Removed}
		if c.File != nil {
			f := c.File
			ch.File = &File{ID: f.Id, Name: f.Name, MimeType: f.MimeType, Trashed: f.Trashed, Modified: parseTime(f.ModifiedTime), SharedWithMe: parseTime(f.SharedWithMeTime)}
			if u := f.LastModifyingUser; u != nil {
				ch.File.LastModifier = Person{Name: u.DisplayName, Email: strings.ToLower(u.EmailAddress), Me: u.Me}
			}
			if u := f.SharingUser; u != nil {
				ch.File.SharingUser = Person{Name: u.DisplayName, Email: strings.ToLower(u.EmailAddress), Me: u.Me}
			}
			for _, o := range f.Owners {
				if o != nil && o.EmailAddress != "" {
					ch.File.OwnerAccounts = append(ch.File.OwnerAccounts, strings.ToLower(o.EmailAddress))
				}
			}
		}
		page.Changes = append(page.Changes, ch)
	}
	return page, nil
}

func (a liveAPI) RecentFiles(ctx context.Context, since time.Time, limit int) ([]File, error) {
	var out []File
	call := a.svc.Files.List().Q(recentQuery(since)).OrderBy("modifiedTime desc").
		IncludeItemsFromAllDrives(true).SupportsAllDrives(true).
		Fields("nextPageToken,files(id,name,mimeType,trashed,modifiedTime)").Context(ctx)
	page := ""
	for len(out) < limit {
		size := int64(min(100, limit-len(out)))
		c := call.PageSize(size)
		if page != "" {
			c = c.PageToken(page)
		}
		r, err := c.Do()
		if err != nil {
			return nil, err
		}
		for _, f := range r.Files {
			out = append(out, File{ID: f.Id, Name: f.Name, MimeType: f.MimeType, Trashed: f.Trashed, Modified: parseTime(f.ModifiedTime)})
		}
		if r.NextPageToken == "" {
			break
		}
		page = r.NextPageToken
	}
	return out, nil
}

func (a liveAPI) Comments(ctx context.Context, fileID string, since time.Time) ([]Comment, error) {
	var out []Comment
	call := a.svc.Comments.List(fileID).IncludeDeleted(true).PageSize(100).Fields(googleapi.Field(commentFields)).Context(ctx)
	if !since.IsZero() {
		call = call.StartModifiedTime(since.UTC().Format(time.RFC3339Nano))
	}
	err := call.Pages(ctx, func(r *driveapi.CommentList) error {
		for _, c := range r.Comments {
			cm := Comment{
				ID: c.Id, Content: c.Content, Anchor: c.Anchor, Resolved: c.Resolved, Deleted: c.Deleted,
				Created: parseTime(c.CreatedTime), Modified: parseTime(c.ModifiedTime), Author: authorOf(c.Author),
			}
			if c.QuotedFileContent != nil {
				cm.Quoted = c.QuotedFileContent.Value
			}
			for _, r := range c.Replies {
				cm.Replies = append(cm.Replies, Reply{
					ID: r.Id, Content: r.Content, Action: r.Action, Deleted: r.Deleted,
					Created: parseTime(r.CreatedTime), Modified: parseTime(r.ModifiedTime), Author: authorOf(r.Author),
				})
			}
			out = append(out, cm)
		}
		return nil
	})
	return out, err
}

func (a liveAPI) Permissions(ctx context.Context, fileID string) ([]Permission, error) {
	var out []Permission
	err := a.svc.Permissions.List(fileID).SupportsAllDrives(true).PageSize(100).
		Fields("nextPageToken,permissions(type,emailAddress,displayName,deleted)").Context(ctx).
		Pages(ctx, func(r *driveapi.PermissionList) error {
			for _, p := range r.Permissions {
				out = append(out, Permission{Type: p.Type, Email: strings.ToLower(p.EmailAddress), DisplayName: p.DisplayName, Deleted: p.Deleted})
			}
			return nil
		})
	return out, err
}

func authorOf(u *driveapi.User) Author {
	if u == nil {
		return Author{}
	}
	return Author{DisplayName: u.DisplayName, Me: u.Me}
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// --- errors -----------------------------------------------------------------

func apiCode(err error) (int, string) {
	var gerr *googleapi.Error
	if !errors.As(err, &gerr) {
		return 0, ""
	}
	reason := ""
	if len(gerr.Errors) > 0 {
		reason = gerr.Errors[0].Reason
	}
	return gerr.Code, reason
}

// isRateLimited reports a quota or transient server error: back off and retry.
func isRateLimited(err error) bool {
	code, reason := apiCode(err)
	switch {
	case code == 429 || code >= 500:
		return true
	case code == 403:
		return reason == "rateLimitExceeded" || reason == "userRateLimitExceeded" || reason == "quotaExceeded" || reason == "sharingRateLimitExceeded"
	}
	return false
}

// isAuthFailure reports a revoked or insufficient grant: nothing works until the
// account is authorized again.
func isAuthFailure(err error) bool {
	code, reason := apiCode(err)
	return code == 401 || (code == 403 && (reason == "insufficientPermissions" || reason == "authError"))
}

// isGone reports a file the account can no longer read.
func isGone(err error) bool {
	code, reason := apiCode(err)
	return code == 404 || (code == 403 && !isRateLimited(err) && !isAuthFailure(err) && reason != "")
}

// isBadPageToken reports a changes cursor Drive no longer accepts.
func isBadPageToken(err error) bool {
	code, _ := apiCode(err)
	return code == 400 || code == 404 || code == 410
}
