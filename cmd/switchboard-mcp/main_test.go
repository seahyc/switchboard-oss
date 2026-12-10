package main

import (
	"sort"
	"testing"

	"github.com/mark3labs/mcp-go/server"

	"github.com/seahyc/switchboard-oss/internal/api"
)

func listed(caps api.Capabilities) map[string]bool {
	s := server.NewMCPServer("switchboard", "test", server.WithToolCapabilities(true))
	registerTools(s, api.NewClient("127.0.0.1:1"), caps)
	out := map[string]bool{}
	for name := range s.ListTools() {
		out[name] = true
	}
	return out
}

var (
	outboundTools = []string{"send", "send_media", "react", "start_chat", "tap_button", "vote_poll"}
	adminTools    = []string{"backfill", "resolve_person_proposal", "set_person_name"}
	readTools     = []string{"list_chats", "read", "search", "grep", "query_sql", "mentions", "get_media", "resolve_person"}
)

func TestReadCredentialListsOnlyReadTools(t *testing.T) {
	tools := listed(api.Capabilities{Role: api.RoleRead})
	for _, name := range readTools {
		if !tools[name] {
			t.Errorf("read tool %q is missing", name)
		}
	}
	for _, name := range append(append([]string{}, outboundTools...), adminTools...) {
		if tools[name] {
			t.Errorf("tool %q must not be listed for a read credential", name)
		}
	}
}

// A read credential never sees send tools, even if a daemon claimed outbound
// was available to it.
func TestReadCredentialNeverListsOutboundTools(t *testing.T) {
	tools := listed(api.Capabilities{Role: api.RoleRead, Outbound: true})
	for _, name := range outboundTools {
		if tools[name] {
			t.Errorf("outbound tool %q listed for a read credential", name)
		}
	}
}

func TestAdminWithoutOutboundHidesSendTools(t *testing.T) {
	tools := listed(api.Capabilities{Role: api.RoleAdmin})
	for _, name := range adminTools {
		if !tools[name] {
			t.Errorf("admin tool %q is missing", name)
		}
	}
	for _, name := range outboundTools {
		if tools[name] {
			t.Errorf("outbound tool %q listed while the daemon has outbound disabled", name)
		}
	}
}

func TestAdminWithOutboundListsEverything(t *testing.T) {
	tools := listed(api.Capabilities{Role: api.RoleAdmin, Outbound: true})
	var missing []string
	for _, group := range [][]string{readTools, adminTools, outboundTools} {
		for _, name := range group {
			if !tools[name] {
				missing = append(missing, name)
			}
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("missing tools: %v", missing)
	}
}
