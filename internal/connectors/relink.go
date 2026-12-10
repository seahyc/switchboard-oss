package connectors

// Relinker is implemented by QR-paired connectors whose session can be revoked
// remotely (e.g. "Log out" on the WhatsApp phone app). The daemon polls
// NeedsRelink and, when it reports true, drives Login again so a fresh QR code
// is produced without a daemon restart.
type Relinker interface {
	NeedsRelink() bool
}
