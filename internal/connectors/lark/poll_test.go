package lark

import (
	"reflect"
	"testing"
)

func TestChangedChats(t *testing.T) {
	cases := []struct {
		name      string
		prev, cur []string
		hot       int
		want      []string
	}{
		{
			name: "first look polls the whole page",
			prev: nil,
			cur:  []string{"a", "b", "c"},
			hot:  2,
			want: []string{"a", "b", "c"},
		},
		{
			name: "no change polls only the hot head",
			prev: []string{"a", "b", "c", "d"},
			cur:  []string{"a", "b", "c", "d"},
			hot:  2,
			want: []string{"a", "b"},
		},
		{
			name: "a chat moving to the top is polled",
			prev: []string{"a", "b", "c", "d"},
			cur:  []string{"c", "a", "b", "d"},
			hot:  0,
			want: []string{"c"},
		},
		{
			// From a real 150 s snapshot: four chats moved above the old head,
			// which also had messages but dropped to fifth.
			name: "old head that dropped below newer activity is still covered by hot",
			prev: []string{"r", "s", "t", "a", "e", "u", "b", "v", "c", "w"},
			cur:  []string{"a", "b", "c", "e", "r", "s", "t", "u", "v", "w"},
			hot:  2,
			want: []string{"a", "b", "c", "e", "r", "s"},
		},
		{
			name: "a chat from below the old page is polled",
			prev: []string{"a", "b", "c"},
			cur:  []string{"z", "a", "b"},
			hot:  0,
			want: []string{"z"},
		},
		{
			name: "chats from below the old page may follow it unchanged",
			prev: []string{"a", "b"},
			cur:  []string{"a", "b", "x", "y"},
			hot:  0,
			want: []string{},
		},
		{
			name: "an old-page chat out of order past the old tail marks everything above it",
			prev: []string{"a", "b", "c"},
			cur:  []string{"b", "c", "x", "a"},
			hot:  0,
			want: []string{"b", "c", "x"},
		},
		{
			name: "hot never runs past the page",
			prev: []string{"a"},
			cur:  []string{"a"},
			hot:  5,
			want: []string{"a"},
		},
		{
			name: "empty page",
			prev: []string{"a"},
			cur:  []string{},
			hot:  2,
			want: []string{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := changedChats(tc.prev, tc.cur, tc.hot)
			if got == nil {
				got = []string{}
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("changedChats(%v, %v, %d) = %v, want %v", tc.prev, tc.cur, tc.hot, got, tc.want)
			}
		})
	}
}

func TestChatTypeCache(t *testing.T) {
	c := &Connector{}
	c.rememberChatTypes([]chatRef{{id: "oc_dm", chatType: "dm"}, {id: "oc_g", chatType: "group"}, {id: ""}})
	if got := c.chatTypes["oc_dm"]; got != "dm" {
		t.Fatalf("oc_dm type = %q, want dm", got)
	}
	if _, ok := c.chatTypes[""]; ok {
		t.Fatal("empty chat id must not be cached")
	}
}
