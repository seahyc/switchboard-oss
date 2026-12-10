package api

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

func DefaultStateDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard")
}

func LoadToken(path string) (string, error) {
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(b))
	if len(token) < 32 {
		return "", fmt.Errorf("API credential must contain at least 32 characters")
	}
	if strings.ContainsAny(token, " \r\n\t") {
		return "", fmt.Errorf("API credential must contain no whitespace")
	}
	return token, nil
}

func LoadOrCreateToken(path string) (string, error) {
	token, err := LoadToken(path)
	if err == nil {
		return token, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	bytes := make([]byte, 32)
	if _, err = rand.Read(bytes); err != nil {
		return "", err
	}
	token = hex.EncodeToString(bytes)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errors.Is(err, os.ErrExist) {
		return LoadToken(path)
	}
	if err != nil {
		return "", err
	}
	_, writeErr := f.WriteString(token + "\n")
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if writeErr != nil {
		return "", writeErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	return token, nil
}

// DefaultAdminTokenFile and DefaultReadTokenFile are where the daemon creates
// its two credentials when no path is given.
func DefaultAdminTokenFile() string { return filepath.Join(DefaultStateDir(), "api.token") }
func DefaultReadTokenFile() string  { return filepath.Join(DefaultStateDir(), "read.token") }

// AdminRequested reports whether the environment asks clients for the
// administrator credential (SWITCHBOARD_ADMIN=1). Without it, and without an
// explicit token, clients use the read-only credential.
func AdminRequested() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("SWITCHBOARD_ADMIN"))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// clientCredential picks the credential a client presents:
//
//  1. admin requested: SWITCHBOARD_ADMIN_TOKEN_FILE, else the default
//     administrator token file;
//  2. SWITCHBOARD_TOKEN (the token itself);
//  3. SWITCHBOARD_TOKEN_FILE;
//  4. the default read-only token file.
//
// The read-only token is the default so that an agent given nothing but the
// CLI or the MCP adapter can search and read, and cannot change or send
// anything. A missing default read token is reported as errNoReadToken so the
// client can try again once the daemon has created it.
func clientCredential(admin bool) (string, error) {
	if admin {
		path := os.Getenv("SWITCHBOARD_ADMIN_TOKEN_FILE")
		if path == "" {
			path = DefaultAdminTokenFile()
		}
		token, err := LoadToken(path)
		if err != nil {
			return "", fmt.Errorf("administrator token: %w", err)
		}
		return token, nil
	}
	if token := strings.TrimSpace(os.Getenv("SWITCHBOARD_TOKEN")); token != "" {
		return token, nil
	}
	if path := os.Getenv("SWITCHBOARD_TOKEN_FILE"); path != "" {
		return LoadToken(path)
	}
	token, err := LoadToken(DefaultReadTokenFile())
	if errors.Is(err, os.ErrNotExist) {
		return "", errNoReadToken
	}
	return token, err
}

var errNoReadToken = errors.New("no read token found: switchboardd creates " +
	"~/.switchboard/read.token when it starts; set SWITCHBOARD_TOKEN_FILE if yours is elsewhere")
