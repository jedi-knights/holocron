package main

import (
	"bufio"
	"crypto/subtle"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jedi-knights/holocron/broker/embed"
)

// loadMQTTCredentials reads a plaintext credentials file where each
// non-empty, non-comment line is `username:password` and returns an
// MQTTAuthFunc that admits only CONNECTs whose UserName matches a
// known user AND whose Password is the constant-time equal of the
// stored value. The user count is returned so the daemon can log
// how many credentials are active.
//
// File format:
//   - lines starting with '#' are comments
//   - trailing whitespace and blank lines are ignored
//   - the first ':' separates user from password; the password may
//     contain colons (common for encoded tokens)
//
// Slice 34 keeps the file in-memory after the daemon starts;
// operator-driven reload belongs to a later slice (mirror the
// denylist SIGHUP pattern if ever needed).
func loadMQTTCredentials(path string) (embed.MQTTAuthFunc, int, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	creds := make(map[string][]byte)
	scanner := bufio.NewScanner(f)
	line := 0
	for scanner.Scan() {
		line++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" || strings.HasPrefix(raw, "#") {
			continue
		}
		idx := strings.IndexByte(raw, ':')
		if idx <= 0 || idx == len(raw)-1 {
			return nil, 0, fmt.Errorf("credentials %s: line %d: expected user:password", path, line)
		}
		user := raw[:idx]
		pass := []byte(raw[idx+1:])
		creds[user] = pass
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, fmt.Errorf("scan %s: %w", path, err)
	}
	if len(creds) == 0 {
		return nil, 0, fmt.Errorf("credentials %s: no entries", path)
	}
	// Return a closure that captures creds. Password compare is
	// constant-time to avoid user-count-dependent timing leaks.
	return func(clientID, user string, pass []byte) (bool, embed.MQTTReasonCode) {
		stored, ok := creds[user]
		if !ok {
			return false, embed.MQTTReasonBadUserNameOrPassword
		}
		if subtle.ConstantTimeCompare(stored, pass) != 1 {
			return false, embed.MQTTReasonBadUserNameOrPassword
		}
		return true, embed.MQTTReasonSuccess
	}, len(creds), nil
}
