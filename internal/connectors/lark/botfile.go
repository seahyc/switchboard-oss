package lark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Lark's upload limits: images for image messages up to 10 MB, files up to 30 MB.
const (
	larkImageMax = 10 << 20
	LarkFileMax  = 30 << 20
)

// BotSendFile implements connectors.BotFileSender: uploads the file as the
// app (tenant token) and sends it as the bot, as an image message when it is an
// image Lark takes, otherwise as a video, voice or file message.
func (c *Connector) BotSendFile(ctx context.Context, req connectors.BotFileRequest) (connectors.BotSent, error) {
	switch {
	case !strings.HasPrefix(req.ChatID, event.PlatformLark+":"):
		return connectors.BotSent{}, fmt.Errorf("lark bot file: chat %q is not a lark chat", req.ChatID)
	case len(req.Data) == 0:
		return connectors.BotSent{}, errors.New("lark bot file: empty file")
	case len(req.Data) > LarkFileMax:
		return connectors.BotSent{}, fmt.Errorf("lark bot file: %d bytes, Lark takes at most %d", len(req.Data), LarkFileMax)
	case strings.TrimSpace(req.Name) == "":
		return connectors.BotSent{}, errors.New("lark bot file: name required")
	}
	send := connectors.BotSendRequest{ChatID: req.ChatID, ReplyTo: req.ReplyTo, InThread: req.InThread}
	if isLarkImage(req.Data) {
		key, err := c.uploadImage(ctx, req.Data)
		if err == nil {
			content, _ := json.Marshal(map[string]string{"image_key": key})
			id, err := c.botSendOnce(ctx, send, "image", string(content), dedupeKey(req.Key, "image"))
			if err != nil {
				return connectors.BotSent{}, err
			}
			return connectors.BotSent{SentID: id, Format: "image"}, nil
		}
		var refused *larkRefused
		if !errors.As(err, &refused) {
			return connectors.BotSent{}, err
		}
		c.log.Warn("lark bot file: image refused, sending it as a file", "chat", req.ChatID, "err", err)
	}
	key, err := c.uploadFile(ctx, req.Name, req.Data)
	if err != nil {
		return connectors.BotSent{}, err
	}
	content, _ := json.Marshal(map[string]string{"file_key": key})
	id, err := c.botSendOnce(ctx, send, larkFileMessage(req.Name), string(content), dedupeKey(req.Key, "file"))
	if err != nil {
		return connectors.BotSent{}, err
	}
	return connectors.BotSent{SentID: id, Format: "file"}, nil
}

func (c *Connector) uploadImage(ctx context.Context, data []byte) (string, error) {
	body := larkim.NewCreateImageReqBodyBuilder().ImageType("message").Image(bytes.NewReader(data)).Build()
	resp, err := c.client.Im.Image.Create(ctx, larkim.NewCreateImageReqBuilder().Body(body).Build())
	if err != nil {
		return "", fmt.Errorf("lark image upload: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("lark image upload: %w", &larkRefused{resp.Code, resp.Msg})
	}
	if resp.Data == nil || resp.Data.ImageKey == nil {
		return "", errors.New("lark image upload: no image key")
	}
	return *resp.Data.ImageKey, nil
}

func (c *Connector) uploadFile(ctx context.Context, name string, data []byte) (string, error) {
	body := larkim.NewCreateFileReqBodyBuilder().FileType(larkFileType(name)).FileName(name).File(bytes.NewReader(data)).Build()
	resp, err := c.client.Im.File.Create(ctx, larkim.NewCreateFileReqBuilder().Body(body).Build())
	if err != nil {
		return "", fmt.Errorf("lark file upload: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("lark file upload: %w", &larkRefused{resp.Code, resp.Msg})
	}
	if resp.Data == nil || resp.Data.FileKey == nil {
		return "", errors.New("lark file upload: no file key")
	}
	return *resp.Data.FileKey, nil
}

// isLarkImage reports whether data is an image Lark takes for an image message.
func isLarkImage(data []byte) bool {
	if len(data) > larkImageMax {
		return false
	}
	switch http.DetectContentType(data) {
	case "image/png", "image/jpeg", "image/gif", "image/webp", "image/bmp":
		return true
	}
	return false
}

// larkFileType is Lark's file_type for an upload: a few types it previews,
// "stream" for anything else.
func larkFileType(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".pdf":
		return "pdf"
	case ".doc", ".docx":
		return "doc"
	case ".xls", ".xlsx":
		return "xls"
	case ".ppt", ".pptx":
		return "ppt"
	case ".mp4":
		return "mp4"
	case ".opus":
		return "opus"
	}
	return "stream"
}

// larkFileMessage is the message type an upload is sent as. Lark refuses a file
// uploaded as mp4 or opus in a plain file message (code 230055).
func larkFileMessage(name string) string {
	switch larkFileType(name) {
	case "mp4":
		return "media"
	case "opus":
		return "audio"
	}
	return "file"
}

var _ connectors.BotFileSender = (*Connector)(nil)
