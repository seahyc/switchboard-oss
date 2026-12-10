package whatsapp

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

type recordingLog struct {
	waLog.Logger
	errs []string
}

func (l *recordingLog) Errorf(msg string, args ...interface{}) {
	l.errs = append(l.errs, fmt.Sprintf(msg, args...))
}
func (l *recordingLog) Warnf(string, ...interface{})  {}
func (l *recordingLog) Debugf(string, ...interface{}) {}
func (l *recordingLog) Infof(string, ...interface{})  {}

// A failed scan is logged as well as cached, so it leaves a trace after the
// next login attempt overwrites the status detail. The underlying error text
// stays out of the log: it can carry protocol payloads.
func TestConsumeQRLogsPairingFailure(t *testing.T) {
	rec := &recordingLog{Logger: waLog.Noop}
	c := &Connector{log: rec}
	ch := make(chan whatsmeow.QRChannelItem, 1)
	ch <- whatsmeow.QRChannelItem{Event: "err-unexpected-state", Error: errors.New("boom")}
	close(ch)

	paired, retry := c.consumeQR(ch, func(connectors.LoginStatus) {})
	if paired || retry {
		t.Fatalf("consumeQR = (%v, %v) for a failed pairing, want (false, false)", paired, retry)
	}
	if len(rec.errs) != 1 || !strings.Contains(rec.errs[0], "err-unexpected-state") || strings.Contains(rec.errs[0], "boom") {
		t.Fatalf("want one error naming the event without the raw error, got %q", rec.errs)
	}
	if !strings.HasPrefix(c.qrDetail, "qr err-unexpected-state") {
		t.Fatalf("qrDetail = %q, want the failed event", c.qrDetail)
	}
}

func TestConsumeQRToleratesNilLogger(t *testing.T) {
	c := &Connector{}
	ch := make(chan whatsmeow.QRChannelItem, 1)
	ch <- whatsmeow.QRChannelItem{Event: "err-client-outdated"}
	close(ch)
	c.consumeQR(ch, func(connectors.LoginStatus) {})
	if c.qrDetail != "qr err-client-outdated" {
		t.Fatalf("qrDetail = %q", c.qrDetail)
	}
}
