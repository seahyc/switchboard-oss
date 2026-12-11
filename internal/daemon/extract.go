package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors/gdrive"
	"github.com/seahyc/switchboard-oss/internal/connectors/lark"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/extract"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Attachment and linked-document text extraction (internal/extract): the worker
// runs in the daemon at low priority, and the parsers run sandboxed in a
// resource-capped group. Results go to the store's media_text and are found by
// Search and Grep next to message text.

// ExtractStatus reports the extraction worker's state and what it has recorded.
func (d *Daemon) ExtractStatus(ctx context.Context) (any, error) {
	stats, err := d.store.MediaTextStats(ctx)
	if err != nil {
		return nil, err
	}
	cursor, upto, ready := d.store.GrepIndexState(ctx)
	out := map[string]any{"enabled": d.extract != nil, "recorded": stats,
		"grep_index": map[string]any{"ready": ready, "indexed_rows": cursor, "rows_to_index": upto}}
	if d.extract != nil {
		out["worker"] = d.extract.Status()
	}
	return out, nil
}

// ExtractNow reads one attachment at once, ahead of the queue.
func (d *Daemon) ExtractNow(ctx context.Context, id string) (any, error) {
	if d.extract == nil {
		return nil, fmt.Errorf("extraction is off (-extract)")
	}
	return d.extract.ExtractNow(ctx, id)
}

// buildGrepIndex indexes, in the background, the messages written before the
// grep index existed; grep scans until it is done (store/grepindex.go).
func (d *Daemon) buildGrepIndex(ctx context.Context) {
	if _, _, ready := d.store.GrepIndexState(ctx); ready {
		return
	}
	start := time.Now()
	d.log.Info("grep index: building")
	if err := d.store.BuildGrepIndex(ctx, 1000, 500*time.Millisecond); err != nil {
		if ctx.Err() == nil {
			d.log.Warn("grep index: build stopped; it resumes at the next start", "err", err)
		}
		return
	}
	_, upto, _ := d.store.GrepIndexState(ctx)
	d.log.Info("grep index: ready", "rows", upto, "took", time.Since(start).Round(time.Second))
}

// docFetcher reads documents linked from messages through the connectors that
// can: Google Drive (any connected account) and Lark (the user's token).
type docFetcher struct {
	d   *Daemon
	cfg extract.Config
	tmp string // private directory for downloaded Drive files
}

// gdrive returns every Google Drive connector instance (one per account), in
// a stable order: a linked file is read with the first account that can.
func (f *docFetcher) gdrive() []*gdrive.Connector {
	var out []*gdrive.Connector
	for _, name := range f.instanceNames() {
		if c, ok := f.d.instances[name].(*gdrive.Connector); ok {
			out = append(out, c)
		}
	}
	return out
}

// lark returns every Lark connector instance; a document is read with the
// first whose user token can.
func (f *docFetcher) lark() []*lark.Connector {
	var out []*lark.Connector
	for _, name := range f.instanceNames() {
		if c, ok := f.d.instances[name].(*lark.Connector); ok {
			out = append(out, c)
		}
	}
	return out
}

// instanceNames lists connector instances, the platform's primary first.
func (f *docFetcher) instanceNames() []string {
	names := make([]string, 0, len(f.d.instances))
	for n := range f.d.instances {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool {
		pi, pj := f.d.connectors[names[i]] != nil, f.d.connectors[names[j]] != nil
		if pi != pj {
			return pi
		}
		return names[i] < names[j]
	})
	return names
}

func (f *docFetcher) Hosts() []string {
	var h []string
	if len(f.gdrive()) > 0 {
		h = append(h, "docs.google.com/", "drive.google.com/")
	}
	if len(f.lark()) > 0 {
		h = append(h, "larksuite.com/docx/", "larksuite.com/wiki/", "feishu.cn/docx/", "feishu.cn/wiki/")
	}
	return h
}

// Links returns "gdrive:<id>" and "lark:docx:<token>" style references.
func (f *docFetcher) Links(text string, max int) []string {
	var out []string
	if len(f.gdrive()) > 0 {
		for _, id := range gdrive.FileIDs(text, max) {
			out = append(out, "gdrive:"+id)
		}
	}
	if len(f.lark()) > 0 {
		for _, l := range lark.DocLinks(text, max) {
			out = append(out, "lark:"+l)
		}
	}
	if len(out) > max {
		out = out[:max]
	}
	return out
}

const maxDocBytes = 32 << 20

func (f *docFetcher) FetchText(ctx context.Context, link string) (title, text, extractor string, err error) {
	switch {
	case strings.HasPrefix(link, "gdrive:"):
		var last error = extract.ErrNoAccess
		for _, g := range f.gdrive() {
			doc, err := g.ExportDoc(ctx, strings.TrimPrefix(link, "gdrive:"), maxDocBytes)
			if errors.Is(err, gdrive.ErrNoAccess) {
				continue
			}
			if err != nil {
				last = err
				continue
			}
			if doc.Body == nil {
				return doc.Title, doc.Text, "drive-export", nil
			}
			text, ex, err := f.extractBody(ctx, doc)
			doc.Body.Close()
			return doc.Title, text, ex, err
		}
		return "", "", "", last
	case strings.HasPrefix(link, "lark:"):
		kind, token, _ := strings.Cut(strings.TrimPrefix(link, "lark:"), ":")
		var last error = extract.ErrNoAccess
		for _, l := range f.lark() {
			title, text, err := l.DocText(ctx, kind, token)
			if err == nil {
				return title, text, "lark-doc", nil
			}
			if !errors.Is(err, lark.ErrDocNoAccess) {
				last = err
			}
		}
		return "", "", "", last
	}
	return "", "", "", extract.ErrNoAccess
}

// extractBody saves a downloaded Drive file privately and reads it sandboxed,
// like an attachment.
func (f *docFetcher) extractBody(ctx context.Context, doc gdrive.Doc) (string, string, error) {
	if err := os.MkdirAll(f.tmp, 0o700); err != nil {
		return "", "", err
	}
	tf, err := os.CreateTemp(f.tmp, "doc-*")
	if err != nil {
		return "", "", err
	}
	defer os.Remove(tf.Name())
	_, err = io.Copy(tf, doc.Body)
	if cerr := tf.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", "", err
	}
	head := make([]byte, 512)
	hf, err := os.Open(tf.Name())
	if err != nil {
		return "", "", err
	}
	n, _ := io.ReadFull(hf, head)
	hf.Close()
	kind := extract.Classify("document", doc.MimeType, doc.Title, head[:n])
	if kind == extract.KindUnsupported || kind == extract.KindAudio || kind == extract.KindVideo {
		return "", "", fmt.Errorf("drive file of type %s: %w", doc.MimeType, extract.ErrUnsupported)
	}
	res, err := extract.Extract(ctx, f.cfg, kind, tf.Name())
	if err != nil {
		return "", "", err
	}
	return res.Text, "drive+" + res.Extractor, nil
}

// annotateHits loads the messages that extracted-text hits belong to, marks
// each with where it matched, and merges them into msgs newest first, keeping
// at most limit. A message already in msgs (its text matched too) is kept once.
func (d *Daemon) annotateHits(ctx context.Context, msgs []event.Message, hits []store.MediaTextHit, limit int) []event.Message {
	if len(hits) == 0 {
		return msgs
	}
	seen := make(map[string]bool, len(msgs))
	for _, m := range msgs {
		seen[m.ID] = true
	}
	for _, h := range hits {
		if seen[h.EventID] {
			continue
		}
		m, ok, err := d.store.MessageByID(ctx, h.EventID)
		if err != nil || !ok {
			continue
		}
		seen[h.EventID] = true
		m.MatchedIn = h.Match()
		msgs = append(msgs, m)
	}
	sortNewestFirst(msgs)
	if limit > 0 && len(msgs) > limit {
		msgs = msgs[:limit]
	}
	return msgs
}

func sortNewestFirst(msgs []event.Message) {
	// insertion sort: the two inputs are each already newest first and short
	for i := 1; i < len(msgs); i++ {
		for j := i; j > 0 && msgs[j].TS.After(msgs[j-1].TS); j-- {
			msgs[j], msgs[j-1] = msgs[j-1], msgs[j]
		}
	}
}
