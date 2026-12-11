package gdrive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"

	"google.golang.org/api/googleapi"
)

// Exporting the text of Drive files that messages link to, so the text is
// searchable with the message (attachment extraction, internal/extract). The
// connector tries each connected account until one can read the file.

// ErrNoAccess means no connected account can read the file.
var ErrNoAccess = errors.New("gdrive: no account can read this file")

// Doc is a Drive file's text, or its bytes when Drive cannot export it as text.
type Doc struct {
	Title    string
	MimeType string
	Text     string        // set for Google Docs, Sheets and Slides
	Body     io.ReadCloser // set for other files (a PDF, an Office file); caller closes
}

// textExporter is implemented by the live API.
type textExporter interface {
	ExportDoc(ctx context.Context, fileID string, maxBytes int64) (Doc, error)
}

var exportAs = map[string]string{
	"application/vnd.google-apps.document":     "text/plain",
	"application/vnd.google-apps.spreadsheet":  "text/csv", // the first sheet
	"application/vnd.google-apps.presentation": "text/plain",
}

func (a liveAPI) ExportDoc(ctx context.Context, fileID string, maxBytes int64) (Doc, error) {
	f, err := a.svc.Files.Get(fileID).SupportsAllDrives(true).Fields("id,name,mimeType,size").Context(ctx).Do()
	if err != nil {
		return Doc{}, err
	}
	d := Doc{Title: f.Name, MimeType: f.MimeType}
	if as, ok := exportAs[f.MimeType]; ok {
		resp, err := a.svc.Files.Export(fileID, as).Context(ctx).Download()
		if err != nil {
			return Doc{}, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
		if err != nil {
			return Doc{}, err
		}
		d.Text = string(b)
		return d, nil
	}
	if strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") {
		return Doc{}, fmt.Errorf("gdrive: %s has no text export", f.MimeType)
	}
	if f.Size > maxBytes {
		return Doc{}, fmt.Errorf("gdrive: file too large (%d bytes)", f.Size)
	}
	resp, err := a.svc.Files.Get(fileID).SupportsAllDrives(true).Context(ctx).Download()
	if err != nil {
		return Doc{}, err
	}
	d.Body = struct {
		io.Reader
		io.Closer
	}{io.LimitReader(resp.Body, maxBytes), resp.Body}
	return d, nil
}

// ExportDoc fetches a Drive file's text (or bytes) with the first connected
// account that can read it.
func (c *Connector) ExportDoc(ctx context.Context, fileID string, maxBytes int64) (Doc, error) {
	c.mu.Lock()
	accs := make([]*account, 0, len(c.order))
	for _, a := range c.order {
		if acc := c.accounts[a]; acc != nil {
			accs = append(accs, acc)
		}
	}
	c.mu.Unlock()
	var last error
	for _, acc := range accs {
		ex, ok := acc.api.(textExporter)
		if !ok {
			continue
		}
		d, err := ex.ExportDoc(ctx, fileID, maxBytes)
		if err == nil {
			return d, nil
		}
		var ge *googleapi.Error
		if errors.As(err, &ge) && (ge.Code == http.StatusNotFound || ge.Code == http.StatusForbidden) {
			continue // this account cannot see it; try the next
		}
		last = err
	}
	if last != nil {
		return Doc{}, last
	}
	return Doc{}, ErrNoAccess
}

// driveLink matches links to Google Docs, Sheets, Slides and Drive files.
var driveLink = regexp.MustCompile(`https://(?:docs|drive)\.google\.com/(?:(?:document|spreadsheets|presentation|file)/(?:u/\d+/)?d/|open\?id=|uc\?(?:export=\w+&)?id=)([A-Za-z0-9_-]{20,})`)

// FileIDs returns the Drive file ids linked in text, in order, without repeats.
func FileIDs(text string, max int) []string {
	var out []string
	seen := map[string]bool{}
	for _, m := range driveLink.FindAllStringSubmatch(text, -1) {
		if !seen[m[1]] {
			seen[m[1]] = true
			out = append(out, m[1])
			if len(out) >= max {
				break
			}
		}
	}
	return out
}
