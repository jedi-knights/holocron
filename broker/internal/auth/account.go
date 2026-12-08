package auth

// AccountVisible reports whether a Principal in account 'viewer' may
// see a resource owned by account 'owner'.
//
// Two rules, both load-bearing for multi-tenancy:
//
//   - The operator (empty account) sees every account's resources.
//     This is what lets an unauthenticated / single-tenant deployment
//     behave as it always has.
//   - A tenant sees only resources in its own account — including
//     *not* seeing operator-owned (empty-account) resources, which
//     are internal and ops-owned.
//
// Every read surface that lists resources across accounts must filter
// through this predicate. Omitting it turns a listing endpoint into a
// tenancy bypass, so the rule lives here rather than being re-derived
// per handler.
func AccountVisible(viewer, owner string) bool {
	if viewer == "" {
		return true
	}
	return viewer == owner
}
