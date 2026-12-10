package whatsapp

import (
	"sort"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// messageFields names the populated top-level fields of a message, so
// unclassified messages can be diagnosed from logs without logging content.
func messageFields(msg *waE2E.Message) []string {
	if msg == nil {
		return nil
	}
	var names []string
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		names = append(names, string(fd.Name()))
		return true
	})
	sort.Strings(names)
	return names
}

// keyOnly reports whether msg carries nothing but key material: a sender-key
// distribution and/or context info, with no content of its own.
func keyOnly(msg *waE2E.Message) bool {
	fields := messageFields(msg)
	if len(fields) == 0 {
		return false
	}
	for _, f := range fields {
		if f != "senderKeyDistributionMessage" && f != "messageContextInfo" {
			return false
		}
	}
	return true
}
