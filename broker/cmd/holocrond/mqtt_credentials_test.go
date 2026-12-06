package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/broker/embed"
)

// writeCreds is a one-liner that writes contents to a temp file in
// t.TempDir() and returns the path.
func writeCreds(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "creds")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	return path
}

// TestLoadMQTTCredentials_AdmitsMatchingPairs is the slice-34
// happy path: the parsed closure admits each user with the
// configured password.
func TestLoadMQTTCredentials_AdmitsMatchingPairs(t *testing.T) {
	// Arrange
	path := writeCreds(t, strings.Join([]string{
		"# comment line",
		"",
		"alice:s3cret",
		"bob:p4ssw0rd",
		"token:abc:de:fg", // password may contain colons
	}, "\n"))

	// Act
	fn, count, err := loadMQTTCredentials(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if count != 3 {
		t.Errorf("count: got %d, want 3", count)
	}

	// Assert
	ok, _ := fn("cid", "alice", []byte("s3cret"))
	if !ok {
		t.Error("alice/s3cret: got reject, want admit")
	}
	ok, _ = fn("cid", "token", []byte("abc:de:fg"))
	if !ok {
		t.Error("colon-in-password: got reject, want admit")
	}
}

// TestLoadMQTTCredentials_RejectsMismatch exercises the reject
// paths — unknown user and wrong password both return
// BadUserNameOrPassword.
func TestLoadMQTTCredentials_RejectsMismatch(t *testing.T) {
	// Arrange
	path := writeCreds(t, "alice:s3cret\n")
	fn, _, err := loadMQTTCredentials(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	// Act + Assert — unknown user.
	ok, reason := fn("cid", "nobody", []byte("whatever"))
	if ok {
		t.Error("unknown user: got admit, want reject")
	}
	if reason != embed.MQTTReasonBadUserNameOrPassword {
		t.Errorf("unknown user reason: got 0x%02x, want 0x86", reason)
	}

	// Wrong password.
	ok, reason = fn("cid", "alice", []byte("wrong"))
	if ok {
		t.Error("wrong password: got admit, want reject")
	}
	if reason != embed.MQTTReasonBadUserNameOrPassword {
		t.Errorf("wrong pw reason: got 0x%02x, want 0x86", reason)
	}
}

// TestLoadMQTTCredentials_RejectsMalformedLine surfaces an error
// instead of silently skipping bad input — the operator's file is
// expected to be well-formed.
func TestLoadMQTTCredentials_RejectsMalformedLine(t *testing.T) {
	// Arrange
	path := writeCreds(t, "alice:s3cret\nbob\n")

	// Act
	_, _, err := loadMQTTCredentials(path)

	// Assert
	if err == nil {
		t.Fatal("expected error for malformed line, got nil")
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Errorf("error should name the bad line, got: %v", err)
	}
}

// TestLoadMQTTCredentials_EmptyFileRejected ensures an empty
// credentials file surfaces an error — an empty AuthFunc would
// silently admit nobody, which is worse than failing to start.
func TestLoadMQTTCredentials_EmptyFileRejected(t *testing.T) {
	// Arrange
	path := writeCreds(t, "# only a comment\n\n")

	// Act
	_, _, err := loadMQTTCredentials(path)

	// Assert
	if err == nil {
		t.Error("empty file: expected error, got nil")
	}
}
