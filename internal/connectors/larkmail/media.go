package larkmail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// attachmentRef locates a Lark Mail attachment: the Lark message id and the
// attachment id. It is the media store's fetch ref (a JSON object, so the
// store treats it as complete).
type attachmentRef struct {
	Message    string `json:"msg"`
	Attachment string `json:"att"`
}

func (r attachmentRef) String() string {
	b, _ := json.Marshal(r)
	return string(b)
}

// maxAttachmentBytes bounds one download.
const maxAttachmentBytes = 64 << 20

// DownloadMedia implements connectors.MediaDownloader: it asks the Mail API
// for the attachment's download URL (read-only) and fetches it.
func (c *Connector) DownloadMedia(ctx context.Context, fetchRef string) (io.ReadCloser, int64, error) {
	var r attachmentRef
	if !strings.HasPrefix(fetchRef, "{") || json.Unmarshal([]byte(fetchRef), &r) != nil || r.Message == "" || r.Attachment == "" {
		return nil, 0, errors.New("larkmail: attachment ref without its message (stored before downloads)")
	}
	data, err := c.get(ctx, "/messages/"+url.PathEscape(r.Message)+"/attachments/download_url", url.Values{"attachment_ids": {r.Attachment}})
	if err != nil {
		return nil, 0, err
	}
	var d struct {
		URLs []struct {
			ID  string `json:"attachment_id"`
			URL string `json:"download_url"`
		} `json:"download_urls"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, 0, fmt.Errorf("larkmail: decode download url: %w", err)
	}
	link := ""
	for _, u := range d.URLs {
		if u.ID == r.Attachment || link == "" {
			link = u.URL
		}
	}
	if link == "" {
		return nil, 0, errors.New("larkmail: no download url for the attachment")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("larkmail: download: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, 0, fmt.Errorf("larkmail: download: http %d", resp.StatusCode)
	}
	return struct {
		io.Reader
		io.Closer
	}{io.LimitReader(resp.Body, maxAttachmentBytes), resp.Body}, resp.ContentLength, nil
}
