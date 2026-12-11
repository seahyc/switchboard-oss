package gmail

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// attachmentRef locates a Gmail attachment: the mailbox, the Gmail message id
// and the attachment id. It is the media store's fetch ref (a JSON object, so
// the store treats it as complete).
type attachmentRef struct {
	Account    string `json:"account"`
	Message    string `json:"msg"`
	Attachment string `json:"att"`
}

func (r attachmentRef) String() string {
	b, _ := json.Marshal(r)
	return string(b)
}

// DownloadMedia implements connectors.MediaDownloader: it reads one attachment
// with users.messages.attachments.get (read-only scope).
func (c *Connector) DownloadMedia(ctx context.Context, fetchRef string) (io.ReadCloser, int64, error) {
	var r attachmentRef
	if !strings.HasPrefix(fetchRef, "{") || json.Unmarshal([]byte(fetchRef), &r) != nil || r.Message == "" || r.Attachment == "" {
		return nil, 0, errors.New("gmail: attachment ref without its message (stored before downloads)")
	}
	acc := c.accountFor(r.Account)
	if acc == nil {
		return nil, 0, fmt.Errorf("gmail: attachment of a mailbox this instance does not read")
	}
	body, err := acc.svc.Users.Messages.Attachments.Get("me", r.Message, r.Attachment).Context(ctx).Do()
	if err != nil {
		return nil, 0, fmt.Errorf("gmail: attachment: %w", err)
	}
	data, err := base64.URLEncoding.DecodeString(body.Data)
	if err != nil {
		if data, err = base64.RawURLEncoding.DecodeString(body.Data); err != nil {
			return nil, 0, fmt.Errorf("gmail: attachment encoding: %w", err)
		}
	}
	return io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
}
