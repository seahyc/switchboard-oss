package lark

import "testing"

func TestMessageLink(t *testing.T) {
	for name, tc := range map[string]struct{ body, want string }{
		"in a thread": {`{"code":0,"data":{"items":[{"chat_id":"oc_a","thread_id":"omt_b","message_position":"-3","thread_message_position":"23"}]}}`,
			"https://applink.larksuite.com/client/thread/open?open_chat_id=oc_a&open_thread_id=omt_b&openchatid=oc_a&openthreadid=omt_b&thread_position=23"},
		"a thread's first message": {`{"code":0,"data":{"items":[{"chat_id":"oc_a","thread_id":"omt_b","message_position":"7","thread_message_position":"-1"}]}}`,
			"https://applink.larksuite.com/client/thread/open?open_chat_id=oc_a&open_thread_id=omt_b&openchatid=oc_a&openthreadid=omt_b&thread_position=-1"},
		"in the chat": {`{"code":0,"data":{"items":[{"chat_id":"oc_a","message_position":"2856"}]}}`,
			"https://applink.larksuite.com/client/chat/open?openChatId=oc_a&position=2856"},
	} {
		if got, err := messageLink([]byte(tc.body)); err != nil || got != tc.want {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
	if _, err := messageLink([]byte(`{"code":230002,"msg":"not in the chat"}`)); err == nil {
		t.Error("a refusal is an error")
	}
}
