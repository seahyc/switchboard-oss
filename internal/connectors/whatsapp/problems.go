package whatsapp

import (
	"fmt"
	"strings"

	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// Problem kinds this connector reports through connectors.ProblemReporter.
const (
	problemUndecryptable  = "undecryptable"   // a message arrived that this device could not read
	problemUnavailable    = "unavailable"     // the sender sent this device no copy at all
	problemAppState       = "app_state_error" // chat-state sync failed (names, archive, mute; missing keys)
	problemDisconnected   = "disconnected"
	problemStreamReplaced = "stream_replaced" // another client took over this session
	problemKeepAlive      = "keepalive_timeout"
	problemLoggedOut      = "logged_out"
	problemTemporaryBan   = "temporary_ban"
	problemConnectFailure = "connect_failure"
	problemStreamError    = "stream_error"
)

// Problems implements connectors.ProblemReporter.
func (c *Connector) Problems() map[string]connectors.ProblemCount { return c.problems.Counts() }

// noteProblem counts the whatsmeow events that mean messages may be missing.
func (c *Connector) noteProblem(evt any) {
	switch v := evt.(type) {
	case *events.UndecryptableMessage:
		switch {
		case v.UnavailableType != "":
			// Intentionally unavailable (e.g. view-once on a companion): not a fault.
		case v.IsUnavailable:
			c.problems.Add(problemUnavailable)
		default:
			c.problems.Add(problemUndecryptable)
		}
	case *events.AppStateSyncError:
		c.problems.Add(problemAppState)
	case *events.Disconnected:
		c.problems.Add(problemDisconnected)
	case *events.StreamReplaced:
		c.problems.Add(problemStreamReplaced)
	case *events.KeepAliveTimeout:
		c.problems.Add(problemKeepAlive)
	case *events.LoggedOut:
		c.problems.Add(problemLoggedOut)
	case *events.TemporaryBan:
		c.problems.Add(problemTemporaryBan)
	case *events.ConnectFailure:
		c.problems.Add(problemConnectFailure)
	case *events.StreamError:
		c.problems.Add(problemStreamError)
	}
}

// problemLogger passes every line through and counts the failures whatsmeow
// only logs: a chat-state patch it cannot decode because the key is missing
// ("didn't find app state key") is logged and retried, never sent as an event,
// yet it is the first sign this device has lost keys and is missing chats.
type problemLogger struct {
	waLog.Logger
	problems *connectors.ProblemLog
}

func withProblemCounts(l waLog.Logger, p *connectors.ProblemLog) waLog.Logger {
	return problemLogger{Logger: l, problems: p}
}

func (l problemLogger) Errorf(msg string, args ...any) {
	l.count(msg, args)
	l.Logger.Errorf(msg, args...)
}

func (l problemLogger) Warnf(msg string, args ...any) {
	l.count(msg, args)
	l.Logger.Warnf(msg, args...)
}

func (l problemLogger) Sub(module string) waLog.Logger {
	return problemLogger{Logger: l.Logger.Sub(module), problems: l.problems}
}

func (l problemLogger) count(msg string, args []any) {
	line := strings.ToLower(fmt.Sprintf(msg, args...))
	if strings.Contains(line, "app state") && (strings.Contains(line, "failed") || strings.Contains(line, "didn't find")) {
		l.problems.Add(problemAppState)
	}
}
