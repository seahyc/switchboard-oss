package comprehend

import (
	"os"
	"strings"
)

// Exclusions are installation-specific, so nothing is excluded by default.
//
//	SWITCHBOARD_EXCLUDED_CHAT_IDS      chat ids separated by whitespace, for
//	                                   example an assistant's own bot chat
//	SWITCHBOARD_EXCLUDED_TEXT_MARKERS  substrings separated by "|" or newlines;
//	                                   a message containing one is skipped, for
//	                                   example the marker a monitoring probe
//	                                   puts in its test messages

// excludedChats reads installation-specific bot and test conversations.
func excludedChats() map[string]bool {
	chats := make(map[string]bool)
	for _, id := range strings.Fields(os.Getenv("SWITCHBOARD_EXCLUDED_CHAT_IDS")) {
		chats[id] = true
	}
	return chats
}

func excludedChat(chatID string) bool { return excludedChats()[chatID] }

// excludedTextMarkers reads the substrings that mark operational probes, which
// must never become commitments.
func excludedTextMarkers() []string {
	var markers []string
	split := func(r rune) bool { return r == '|' || r == '\n' || r == '\r' }
	for _, m := range strings.FieldsFunc(os.Getenv("SWITCHBOARD_EXCLUDED_TEXT_MARKERS"), split) {
		if m = strings.TrimSpace(m); m != "" {
			markers = append(markers, m)
		}
	}
	return markers
}

// likeContains builds a LIKE pattern that matches text containing s literally.
// Use it with ESCAPE '\'.
func likeContains(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(s) + "%"
}
