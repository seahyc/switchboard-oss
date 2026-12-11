package gdrive

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

const defaultTokenURI = "https://oauth2.googleapis.com/token"

// credential is one account's OAuth refresh grant.
type credential struct {
	Email        string   `json:"email"`
	RefreshToken string   `json:"refresh_token"`
	ClientID     string   `json:"client_id"`
	ClientSecret string   `json:"client_secret"`
	TokenURI     string   `json:"token_uri"`
	Scopes       []string `json:"scopes"`
}

// loadCredentials reads a private credential file: a JSON list of account
// records (the Gmail connector's format), or one authorized_user object as
// Google's tools write it. Each record needs an email, a refresh token, a client
// id and secret, and a scope that can read comments of files shared with the
// account (drive or drive.readonly). Only Google's token endpoints are accepted.
func loadCredentials(path string) ([]credential, error) {
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		return nil, fmt.Errorf("gdrive: read credentials file: %w", err)
	}
	var records []credential
	if trimmed := bytes.TrimSpace(b); len(trimmed) > 0 && trimmed[0] == '{' {
		var one credential
		if err := json.Unmarshal(trimmed, &one); err != nil {
			return nil, fmt.Errorf("gdrive: parse credentials file: %w", err)
		}
		records = []credential{one}
	} else if err := json.Unmarshal(b, &records); err != nil {
		return nil, fmt.Errorf("gdrive: parse credentials file: %w", err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("gdrive: credentials file has no account records")
	}
	seen := map[string]bool{}
	out := make([]credential, 0, len(records))
	for i, r := range records {
		r.Email = strings.ToLower(strings.TrimSpace(r.Email))
		if r.Email == "" || strings.TrimSpace(r.RefreshToken) == "" || strings.TrimSpace(r.ClientID) == "" || strings.TrimSpace(r.ClientSecret) == "" {
			return nil, fmt.Errorf("gdrive: credentials record %d is missing email, refresh_token, client_id or client_secret", i)
		}
		if seen[r.Email] {
			return nil, fmt.Errorf("gdrive: credentials file names account %q twice", r.Email)
		}
		seen[r.Email] = true
		r.TokenURI = strings.TrimSpace(r.TokenURI)
		if r.TokenURI == "" {
			r.TokenURI = defaultTokenURI
		}
		if !allowedTokenURI(r.TokenURI) {
			return nil, fmt.Errorf("gdrive: credentials record %d has an untrusted token_uri", i)
		}
		out = append(out, r)
	}
	return out, nil
}

// hasDriveReadScope reports a grant that can list changes and read comments on
// every file the account sees. drive.file covers only files the app created, so
// it is not enough. A record without a scope list is let through: Google's own
// authorized_user files often omit it, and the first call reports a missing grant.
func (c credential) hasDriveReadScope() bool {
	if len(c.Scopes) == 0 {
		return true
	}
	for _, s := range c.Scopes {
		switch strings.TrimSpace(s) {
		case "https://www.googleapis.com/auth/drive", "https://www.googleapis.com/auth/drive.readonly":
			return true
		}
	}
	return false
}

func allowedTokenURI(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Port() != "" {
		return false
	}
	if strings.EqualFold(u.Host, "oauth2.googleapis.com") && u.Path == "/token" {
		return true
	}
	return strings.EqualFold(u.Host, "accounts.google.com") && u.Path == "/o/oauth2/token"
}
