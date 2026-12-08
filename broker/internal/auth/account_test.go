package auth_test

import (
	"testing"

	"github.com/jedi-knights/holocron/broker/internal/auth"
)

// TestAccountVisible pins the tenancy predicate every read surface
// filters through. The operator (empty account) sees everything; a
// tenant sees only its own account. These two rules are what keep
// /api/v1/topics from being a tenancy bypass, so they are tested as
// a contract rather than left implicit in a handler.
func TestAccountVisible(t *testing.T) {
	tests := []struct {
		name   string
		viewer string
		owner  string
		want   bool
	}{
		{name: "operator sees operator-owned", viewer: "", owner: "", want: true},
		{name: "operator sees tenant-owned", viewer: "", owner: "acme", want: true},
		{name: "tenant sees own account", viewer: "acme", owner: "acme", want: true},
		{name: "tenant cannot see other tenant", viewer: "acme", owner: "globex", want: false},
		{name: "tenant cannot see operator-owned", viewer: "acme", owner: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange / Act
			got := auth.AccountVisible(tt.viewer, tt.owner)

			// Assert
			if got != tt.want {
				t.Errorf("AccountVisible(%q, %q) = %v, want %v", tt.viewer, tt.owner, got, tt.want)
			}
		})
	}
}
