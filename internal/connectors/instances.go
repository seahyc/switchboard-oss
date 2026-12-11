package connectors

// AccountHealth is implemented by connectors that know the account ids they
// read as ("gmail:<address>", "lark:<open id>"), for health and routing.
type AccountHealth interface {
	AccountIDs() []string
}

// ChatOwner is implemented by connectors that can tell whether a chat belongs
// to one of their accounts. When a platform has several instances, sends and
// backfills of a chat go to the instance that owns it, else to the primary.
type ChatOwner interface {
	OwnsChat(chatID string) bool
}

// BotAccounts is implemented by connectors that read as a bot of their own as
// well as a user (a Lark app): the bot's account ids, which are never the user.
type BotAccounts interface {
	BotAccountIDs() []string
}
