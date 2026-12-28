package connectors

import (
	"context"
	"errors"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// ErrNoBot is returned when a platform's connector has no bot of its own.
var ErrNoBot = errors.New("no bot on this platform")

// ErrBotNotAllowed is returned when the bot allow list does not let the bot
// write to a chat or message.
var ErrBotNotAllowed = errors.New("not allowed for the bot")

// ErrBotRateLimited is returned when a cap on the bot's acknowledgements of
// requests is reached.
var ErrBotRateLimited = errors.New("bot acknowledgement cap reached")

// BotInboxItem is one message a platform delivered to the connector's bot
// because it was addressed to the bot: a direct chat with the bot, a group
// message that mentions it, or a group reply in a thread the bot is part of. It is what an agent that answers as the bot reads
// from its bot account's inbox (GET /accounts/<account>/inbox). Ids carry the platform prefix ("lark:oc_…", "lark:om_…")
// except SenderID, which is the platform's own user id (a Lark open_id).
type BotInboxItem struct {
	// ID is the canonical message id, also the inbox's idempotency key.
	ID       string `json:"id"`
	Platform string `json:"platform"`
	ChatID   string `json:"chat_id"`
	// ChatType is the canonical chat type: "dm" (a direct chat with the bot) or "group".
	ChatType string `json:"chat_type"`
	// ThreadID is the platform's thread (topic) id when the message is in one.
	ThreadID string `json:"thread_id,omitempty"`
	// RootID / ParentID are the canonical ids of the thread's first message and
	// of the message this one replies to, when it replies.
	RootID   string `json:"root_id,omitempty"`
	ParentID string `json:"parent_id,omitempty"`
	SenderID string `json:"sender_id"`
	// SenderName is the sender's name, when the platform gave or the
	// connector could look it up.
	SenderName string `json:"sender_name,omitempty"`
	// ChatName is the group's name, when the connector could look it up.
	ChatName string `json:"chat_name,omitempty"`
	// MsgType is the platform's message type (text, post, image, file, …).
	MsgType string `json:"msg_type"`
	// Text is the readable text: mentions of other people as "@Name", the bot's
	// own mention removed. Empty for a message without text (an image).
	Text string `json:"text"`
	// Attachments name what the message carries besides text (type and name only).
	Attachments []BotAttachment `json:"attachments,omitempty"`
	// TS is the platform's creation time, RFC 3339.
	TS string `json:"ts"`
	// Via is "thread" for a group message that does not mention the bot but
	// replies in a thread the bot is part of; empty otherwise. Such a message
	// continues a conversation, so it is never a request from someone new.
	Via string `json:"via,omitempty"`
	// Reason says why the message is in the inbox: ReasonDM (a direct chat
	// with the bot), ReasonMention (it mentions the bot), ReasonThreadReply (a
	// group reply, without a mention, to a message the bot's app sent or that
	// mentions the bot) or ReasonThreadRoot (a group message, without a
	// mention, in a thread whose first message is one of those). Only a
	// mention or a direct chat says the message is for the bot; a thread
	// reason says only that it may be.
	Reason string `json:"reason,omitempty"`
	// OtherMentions counts the message's @mentions of anyone but the bot
	// (people, other bots, @all). A mention with none is addressed to the bot
	// alone, however short ("cc @bot"); one with others may only copy it.
	// Always present for a group message (a pointer, so 0 is sent), absent
	// for a direct message and from older Switchboards.
	OtherMentions *int `json:"other_mentions,omitempty"`
	// ReasonID is, for a thread reason, the message that made it one: the
	// parent or the thread's root.
	ReasonID string `json:"reason_id,omitempty"`
	// BotThread is true for a group message in a thread the bot's own app has
	// posted in (within the last 30 days), or that replies to a message it
	// sent, whatever program posted that message. The message may answer or
	// acknowledge something the bot said, or be people talking among
	// themselves; the reader judges. A message that only mentions the bot does
	// not count. Absent from older Switchboards and for a direct message.
	BotThread bool `json:"bot_thread,omitempty"`
	// Thread is, for a thread reason, the thread's earlier messages from the
	// archive, oldest first: its first message, then at most BotThreadMax of
	// the latest before this one. It lets the reader judge who the message is
	// meant for. Absent when the archive has none.
	Thread []BotThreadMessage `json:"thread,omitempty"`
	// Parent is the message this one replies to, from the archive (read from
	// the platform when the archive lacked it), so the agent sees what is
	// being replied to. Absent when it could not be found.
	Parent *BotInboxParent `json:"parent,omitempty"`
	// PostedBy is the work session that sent, as the bot, the message this one
	// answers (or the last in its thread), so the agent knows what was said in
	// its name and where to read the work behind it. Absent when the agent's
	// own runtime sent it, or nobody said.
	PostedBy *BotPostedBy `json:"posted_by,omitempty"`
	// Held is set while another session has this conversation: the message is
	// that session's to answer, and the agent leaves it until
	// GET /conversations/route says otherwise.
	Held *BotHeld `json:"held,omitempty"`
}

// BotPostedBy names the session that posted as the bot.
type BotPostedBy struct {
	MessageID string `json:"message_id"`
	Session   string `json:"session"`
	Title     string `json:"title,omitempty"`
	About     string `json:"about,omitempty"`
}

// BotHeld names the session a conversation is held by.
type BotHeld struct {
	Hold    int64  `json:"hold"`
	Target  string `json:"target"`
	Session string `json:"session"`
	Topic   string `json:"topic,omitempty"`
}

// BotInboxParent is the message a bot inbox message replies to.
type BotInboxParent struct {
	ID         string `json:"id"`
	MsgType    string `json:"msg_type,omitempty"`
	SenderID   string `json:"sender_id,omitempty"`
	SenderName string `json:"sender_name,omitempty"`
	// Text is the parent's stored text: for a Lark merge_forward, the
	// transcript of the forwarded messages. Cut at BotParentTextMax, with
	// Truncated set; the whole text is in the archive.
	Text      string `json:"text"`
	Truncated bool   `json:"truncated,omitempty"`
	TS        string `json:"ts,omitempty"`
}

// Reasons a message is in the bot inbox (BotInboxItem.Reason).
const (
	ReasonDM          = "dm"
	ReasonMention     = "mention"
	ReasonThreadReply = "thread_reply"
	ReasonThreadRoot  = "thread_root"
	// ReasonCardAction is a tap on a button of a card the bot sent
	// (MsgTypeCardAction).
	ReasonCardAction = "card_action"
)

// BotThreadMessage is an earlier message of a bot inbox message's thread.
type BotThreadMessage struct {
	ID         string `json:"id"`
	SenderID   string `json:"sender_id,omitempty"`
	SenderName string `json:"sender_name,omitempty"`
	// FromApp is set when an app (a bot, such as this bot's own app), not a
	// person, sent it. One app may be used by more than one program.
	FromApp bool `json:"from_app,omitempty"`
	// Text is the stored text, mentions as "@Name", cut at BotThreadTextMax.
	Text      string `json:"text"`
	Truncated bool   `json:"truncated,omitempty"`
	TS        string `json:"ts,omitempty"`
}

// BotThreadMax bounds the messages of BotInboxItem.Thread besides the first;
// BotThreadTextMax bounds the text of each, in bytes.
const (
	BotThreadMax     = 30
	BotThreadTextMax = 2000
)

// BotParentTextMax bounds BotInboxParent.Text, in bytes.
const BotParentTextMax = 48000

// BotAttachment describes a file or image on a bot inbox message.
type BotAttachment struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

// BotSendRequest is a message sent as the connector's bot (never as the user).
type BotSendRequest struct {
	// ChatID is the canonical chat id ("lark:oc_…").
	ChatID string
	// Text is the message. Markdown unless Plain is set.
	Text string
	// Plain sends Text as plain text instead of Markdown.
	Plain bool
	// Card sends Text (Markdown) as a card the bot can edit later with
	// BotEdit, for a message that shows progress (a task's checklist).
	Card bool
	// Title, with Card, is the card's header: what a notification shows.
	Title string
	// Buttons, with Card, are tap targets under the card's text. A tap comes
	// back in the bot inbox as a "card_action" item from the person who
	// tapped, its text the button's Value as JSON. Editing the card (BotEdit)
	// replaces them.
	Buttons []BotButton
	// Input, with Card, is a text box above the buttons. A tap on any of them
	// then also reports what the person typed (see BotInput).
	Input *BotInput
	// ReplyTo is the canonical id of the message to reply to (optional).
	ReplyTo string
	// InThread posts the reply in the replied-to message's thread.
	InThread bool
	// By is the agent target of the credential that sends (its wake_target):
	// a reply in a conversation another target holds is refused.
	By string
	// Key makes the send idempotent: a retry with the same key within the
	// platform's window (an hour on Lark) does not post a second message.
	Key string
	// AckFor names a request (a bot inbox message from someone the bot does
	// not serve on its own) this message acknowledges, before its owner
	// decides, or closes after a rejection. ReplyTo must be the same message.
	AckFor string
}

// BotButton is one button of a bot's card: its label, what a tap reports
// (Value, a flat string map) and its look ("primary", "danger", "text" or default).
type BotButton struct {
	Text  string            `json:"text"`
	Value map[string]string `json:"value"`
	Style string            `json:"style,omitempty"`
}

// BotInput is a text box on a bot's card. What was typed comes back with the
// tap: the inbox item's text is the button's value with the words added under
// BotInputKey. An approving button tapped while the box holds words is not the
// owner's approval (docs/SELF_HOSTING.md): words say what should change.
type BotInput struct {
	Label       string `json:"label,omitempty"`
	Placeholder string `json:"placeholder,omitempty"`
	// Value is what the box holds at first, such as words that could not be used.
	Value string `json:"value,omitempty"`
}

// BotInputKey is the key of the typed words in a card_action item's text.
const BotInputKey = "input"

// MaxBotInput bounds a BotInput's value, in characters: Lark's own limit.
const MaxBotInput = 1000

// BotEditRequest replaces a card the bot sent: its text, header, input and buttons
// (none unless given). A line "---" in the text divides it.
type BotEditRequest struct {
	MessageID string
	Text      string
	Title     string
	Buttons   []BotButton
	Input     *BotInput
}

// MsgTypeCardAction is a bot inbox item's MsgType for a tap on a button of a
// card the bot sent: ParentID is the card, Text the button's Value as JSON.
const MsgTypeCardAction = "card_action"

// BotFileRequest is a file sent as the connector's bot: an image message when
// the platform takes it as one, otherwise a file message.
type BotFileRequest struct {
	ChatID   string
	ReplyTo  string
	InThread bool
	Key      string
	// Name is the file name people see (and its extension, the file's type).
	Name string
	Data []byte
	// By: see BotSendRequest.
	By string
}

// BotLinker is a bot that can say where a message opens in the platform's own
// app: at the message, in its thread. Optional.
type BotLinker interface {
	MessageLink(ctx context.Context, msgID string) (string, error)
}

// BotFileSender is a bot that can also send files. Optional: a platform
// without it answers ErrNoBot for files.
type BotFileSender interface {
	BotSendFile(ctx context.Context, req BotFileRequest) (BotSent, error)
}

// BotSent is what a bot send produced.
type BotSent struct {
	SentID string `json:"sent_id"`
	// Format is how it went out: "markdown" or "text" (Markdown the platform
	// refused is sent again as plain text), "card", or for a file "image" or "file".
	Format string `json:"format"`
}

// BotIdentity names the connector's bot on its platform.
type BotIdentity struct {
	// ID is the bot's user id on the platform (a Lark open_id).
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
	// AppID is the app's id (a Lark "cli_…"), the sender id of every message any
	// program posts as the bot; empty when not known.
	AppID string `json:"app_id,omitempty"`
}

// BotMessenger is implemented by connectors that also run a bot of their own
// (the Lark app's bot). The bot is a separate identity from the user: what it
// sends never appears to come from the user, and what it receives is only what
// people addressed to it.
type BotMessenger interface {
	// BotSend sends a message as the bot.
	BotSend(ctx context.Context, req BotSendRequest) (BotSent, error)
	// BotEdit replaces a card the bot sent (BotSendRequest.Card).
	BotEdit(ctx context.Context, req BotEditRequest) error
	// BotReact puts the bot's emoji reaction on a message.
	BotReact(ctx context.Context, msgID, emoji string) error
	// BotIdentity reports the bot's id and name.
	BotIdentity(ctx context.Context) (BotIdentity, error)
}

// BotInboxView is a bot connector that can tell, from the archive, whether a
// message its bot account saw addresses the bot, and give its inbox item:
// the bot account's inbox is a view of its feed.
type BotInboxView interface {
	BotInboxItemFromArchive(ctx context.Context, m event.Message) (BotInboxItem, bool)
}

// BotTasker is a bot connector whose bot can be given tasks (Lark's task
// agents: a task with the app as its assignee). The bot works on such a task
// as itself: it comments, sets the agent status shown on the task, appends to
// the task's step log and reports an execution's state.
type BotTasker interface {
	// BotTask does one write on a task assigned to the bot. mayAsk reports
	// whether a person may give the bot work (the bot allow list); a task made by
	// anyone else is refused, as is one not assigned to this bot.
	BotTask(ctx context.Context, req BotTaskRequest, mayAsk func(userID string) bool) (BotTaskResult, error)
}

// BotTaskRequest is one write on a task assigned to the bot.
type BotTaskRequest struct {
	Platform string `json:"platform"`
	TaskGUID string `json:"task_guid"`
	// Op: "comment" (Text), "status" (Status 1-4: not started, running,
	// waiting for a person, done; Progress a short line), "steps" (Steps, the
	// step log) or "report" (State: running, blocked, completed, stopped,
	// failed, for the execution ExecutionID that started the work).
	Op          string   `json:"op"`
	Text        string   `json:"text,omitempty"`
	Status      int      `json:"status,omitempty"`
	Progress    string   `json:"progress,omitempty"`
	Steps       []string `json:"steps,omitempty"`
	State       string   `json:"state,omitempty"`
	ExecutionID string   `json:"execution_id,omitempty"`
}

// BotTaskResult is what a task write made.
type BotTaskResult struct {
	CommentID string `json:"comment_id,omitempty"`
}

// BotDocReader is a bot connector that can read the text of a Lark document
// as its app. It is the narrow bot ability behind GET
// /accounts/<account>/doc: read-only, and only documents the app can open.
type BotDocReader interface {
	BotDocText(ctx context.Context, kind, token string) (title, text string, err error)
}
