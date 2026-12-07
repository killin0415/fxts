package repo

import (
	"context"
	"fmt"
	"fxts_gateway/internal/model"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/itest"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// TestDatabase drives the real queries. It is skipped unless INTEGRATION=1 and
// DATABASE_URL points at a reachable Postgres, so `go test ./...` stays runnable
// without one (fxts_common/itest).
func TestDatabase(t *testing.T) {
	itest.Require(t)

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping database tests")
	}

	ctx := context.Background()
	db, err := Open(ctx, dsn, 2)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		t.Fatalf("ApplySchema: %v", err)
	}
	// Applying twice must be a no-op.
	if err := db.ApplySchema(ctx); err != nil {
		t.Fatalf("ApplySchema (second run): %v", err)
	}

	users := NewUsers(db)
	tokens := NewTokens(db)

	suffix := uuid.New().String()[:8]
	username := "itest-" + suffix
	email := username + "@example.com"
	otherCaseEmail := strings.ToUpper(username) + "@EXAMPLE.COM"

	id := uuid.New()
	created, err := users.Create(ctx, id, username, email, "hash-1", model.RoleUser)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { _ = users.Delete(context.Background(), id) })

	if created.ID != id || created.Username != username || created.Role != model.RoleUser || created.Status != model.StatusActive {
		t.Errorf("Create returned %+v", created)
	}
	if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Errorf("timestamps not returned: %+v", created)
	}

	if _, err := users.Create(ctx, uuid.New(), username, "someone@example.com", "hash", model.RoleUser); err != ErrDuplicateUsername {
		t.Errorf("duplicate username = %v, want ErrDuplicateUsername", err)
	}
	if _, err := users.Create(ctx, uuid.New(), "itest-"+suffix+"-2", email, "hash", model.RoleUser); err != ErrDuplicateEmail {
		t.Errorf("duplicate email (same case) = %v, want ErrDuplicateEmail", err)
	}
	if _, err := users.Create(ctx, uuid.New(), "itest-"+suffix+"-3", otherCaseEmail, "hash", model.RoleUser); err != ErrDuplicateEmail {
		t.Errorf("duplicate email (other case) = %v, want ErrDuplicateEmail", err)
	}

	found, err := users.GetByUsername(ctx, username)
	if err != nil {
		t.Fatalf("GetByUsername: %v", err)
	}
	if found.ID != id || found.PasswordHash != "hash-1" {
		t.Errorf("GetByUsername returned %+v", found)
	}
	if _, err := users.GetByID(ctx, uuid.New()); err != ErrNoUser {
		t.Errorf("GetByID(unknown) = %v, want ErrNoUser", err)
	}

	renamed := "itest-renamed-" + suffix
	newEmail := "renamed." + username + "@example.com"
	updated, err := users.UpdateProfile(ctx, id, &renamed, &newEmail)
	if err != nil {
		t.Fatalf("UpdateProfile: %v", err)
	}
	if updated.ID != id || updated.Username != renamed {
		t.Errorf("UpdateProfile returned %+v, want the same id and the new username", updated)
	}
	// A rename must advance updated_at, since the row really changed.
	if !updated.UpdatedAt.After(created.UpdatedAt) {
		t.Errorf("updated_at = %v, want later than the original %v", updated.UpdatedAt, created.UpdatedAt)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE users SET status='suspended' WHERE id=$1", pguuid.To(id)); err != nil {
		t.Fatal(err)
	}
	if _, err := users.UpdateProfile(ctx, id, &username, nil); err != ErrUserSuspended {
		t.Fatalf("profile patch after suspension: got %v, want ErrUserSuspended", err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE users SET status='active' WHERE id=$1", pguuid.To(id)); err != nil {
		t.Fatal(err)
	}
	if _, err := users.GetByUsername(ctx, username); err != ErrNoUser {
		t.Errorf("GetByUsername(old name) = %v, want ErrNoUser", err)
	}

	if err := tokens.Store(ctx, "before-"+suffix, id, time.Now().Add(time.Hour), "hash-1"); err != nil {
		t.Fatal(err)
	}
	// Hold the refresh row so the password UPDATE can run but its revocation
	// cannot. Cancellation must roll back both parts of the operation.
	lock, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = lock.Exec(ctx, `SELECT jti FROM refresh_tokens WHERE user_id=$1 FOR UPDATE`, pguuid.To(id)); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	changeErr := users.ChangePasswordAndRevoke(limited, id, "hash-1", "hash-2")
	cancel()
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if changeErr == nil {
		t.Fatal("blocked revocation succeeded")
	}
	unchanged, err := users.GetByID(ctx, id)
	if err != nil || unchanged.PasswordHash != "hash-1" {
		t.Fatal("password changed after revocation failed")
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id=$1", pguuid.To(id)); n != 1 {
		t.Fatal("refresh row lost after rollback")
	}

	if err := users.ChangePasswordAndRevoke(ctx, id, "hash-1", "hash-2"); err != nil {
		t.Fatalf("UpdatePassword: %v", err)
	}
	// An overlapping login can finish its credential comparison before the change.
	// Its store must not resurrect the session using that stale read.
	if err := tokens.Store(ctx, "stale-"+suffix, id, time.Now().Add(time.Hour), "hash-1"); err != ErrCredentialChanged {
		t.Fatalf("stale issuance = %v", err)
	}
	if err := users.ChangePasswordAndRevoke(ctx, id, "hash-1", "hash-3"); err != ErrCredentialChanged {
		t.Fatalf("stale password writer = %v", err)
	}
	var remaining int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM refresh_tokens WHERE user_id=$1", pguuid.To(id)).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("atomic password change did not revoke refresh row: count=%d err=%v", remaining, err)
	}
	after, err := users.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID after UpdatePassword: %v", err)
	}
	if after.PasswordHash != "hash-2" {
		t.Errorf("password_hash = %q, want hash-2", after.PasswordHash)
	}
	if err := users.ChangePasswordAndRevoke(ctx, uuid.New(), "hash-1", "hash-3"); err != ErrNoUser {
		t.Errorf("UpdatePassword(unknown) = %v, want ErrNoUser", err)
	}

	// The refresh token table keeps exactly one row per user.
	first, second := "jti-"+suffix, "jti-2-"+suffix
	if err := tokens.Store(ctx, first, id, time.Now().Add(time.Hour), "hash-2"); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if err := tokens.Store(ctx, second, id, time.Now().Add(2*time.Hour), "hash-2"); err != nil {
		t.Fatalf("Store (replacement): %v", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", pguuid.To(id)); n != 1 {
		t.Errorf("rows for one user = %d, want 1 (a new login replaces the old token)", n)
	}

	ok, err := tokens.Rotate(ctx, second, "jti-3-"+suffix, id, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if !ok {
		t.Error("Rotate of the current token reported false")
	}
	ok, err = tokens.Rotate(ctx, second, "jti-4-"+suffix, id, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("Rotate (replay): %v", err)
	}
	if ok {
		t.Error("Rotate of a replayed token reported true")
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", pguuid.To(id)); n != 1 {
		t.Errorf("rows after a replayed rotate = %d, want 1 (a replay revokes nothing)", n)
	}

	if err := tokens.DeleteByUser(ctx, id); err != nil {
		t.Fatalf("DeleteByUser: %v", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", pguuid.To(id)); n != 0 {
		t.Errorf("rows after DeleteByUser = %d, want 0", n)
	}
	if err := tokens.DeleteByUser(ctx, uuid.New()); err != nil {
		t.Errorf("DeleteByUser(unknown) = %v, want nil", err)
	}

	// A password-change revoke followed by account deletion must leave nothing.
	if err := tokens.Store(ctx, "jti-5-"+suffix, id, time.Now().Add(time.Hour), "hash-2"); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if err := users.Delete(ctx, id); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := users.Delete(ctx, id); err != ErrNoUser {
		t.Errorf("second Delete = %v, want ErrNoUser", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", pguuid.To(id)); n != 0 {
		t.Errorf("orphaned refresh rows = %d, want 0 (ON DELETE CASCADE)", n)
	}
}

// TestPurgeExpired drives the cleanup statement: it drains anything already
// expired first, then asserts the limit, the boundary at exactly the cutoff, and
// that unexpired rows survive. Skips, like TestDatabase, unless INTEGRATION=1 and
// DATABASE_URL is reachable.
func TestPurgeExpired(t *testing.T) {
	itest.Require(t)

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping database tests")
	}

	ctx := context.Background()
	db, err := Open(ctx, dsn, 2)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		t.Fatalf("ApplySchema: %v", err)
	}
	users := NewUsers(db)
	tokens := NewTokens(db)

	cutoff := time.Now()

	// Drain anything already expired, so the counts below describe this test's
	// rows only. That includes rows left by other runs and by real sessions,
	// which is exactly what the worker would do on its first tick.
	if _, err := tokens.PurgeExpired(ctx, cutoff, 1000); err != nil {
		t.Fatalf("PurgeExpired (drain): %v", err)
	}

	suffix := uuid.New().String()[:8]

	// One row per user is the table's rule, so several expired rows need several
	// accounts. Deleting the accounts cascades away any token rows still there.
	// Registered as a defer, not t.Cleanup, because deferred calls run before
	// t.Cleanup functions: cleanup has to happen while the pool is still open.
	var userIDs []uuid.UUID
	defer func() {
		for _, id := range userIDs {
			if err := users.Delete(context.Background(), id); err != nil {
				t.Logf("cleanup account %s: %v", id, err)
			}
		}
	}()

	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("itest-purge-%d-%s", i, suffix)
		id := uuid.New()
		if _, err := users.Create(ctx, id, name, name+"@example.com", "hash", model.RoleUser); err != nil {
			t.Fatalf("Create: %v", err)
		}
		userIDs = append(userIDs, id)
	}

	expired := []time.Time{cutoff.Add(-time.Hour), cutoff.Add(-2 * time.Hour), cutoff.Add(-3 * time.Hour)}
	alive := []time.Time{cutoff.Add(time.Hour), cutoff} // the second is exactly at cutoff

	for i, at := range expired {
		insertToken(ctx, t, db, fmt.Sprintf("purge-old-%d-%s", i, suffix), userIDs[i], at)
	}
	for i, at := range alive {
		insertToken(ctx, t, db, fmt.Sprintf("purge-live-%d-%s", i, suffix), userIDs[3+i], at)
	}

	oldWhere := "refresh_tokens WHERE jti LIKE $1 AND expires_at < $2"
	liveWhere := "refresh_tokens WHERE jti LIKE $1 AND expires_at >= $2"
	oldLike := "purge-old-%" + suffix
	liveLike := "purge-live-%" + suffix

	// Bounded: one call deletes at most limit rows and never touches unexpired
	// ones, which is what keeps a live session refreshable.
	deleted, err := tokens.PurgeExpired(ctx, cutoff, 2)
	if err != nil {
		t.Fatalf("PurgeExpired: %v", err)
	}
	if deleted != 2 {
		t.Errorf("first PurgeExpired deleted %d, want 2 (the limit)", deleted)
	}
	if n := countRows(ctx, t, db, oldWhere, oldLike, cutoff); n != 1 {
		t.Errorf("expired rows left = %d, want 1", n)
	}
	if n := countRows(ctx, t, db, liveWhere, liveLike, cutoff); n != 2 {
		t.Errorf("unexpired rows = %d, want 2 (a row at cutoff is not expired)", n)
	}

	// Draining: the next call takes the remainder, and a third finds nothing.
	deleted, err = tokens.PurgeExpired(ctx, cutoff, 2)
	if err != nil {
		t.Fatalf("PurgeExpired (remainder): %v", err)
	}
	if deleted != 1 {
		t.Errorf("second PurgeExpired deleted %d, want 1", deleted)
	}
	deleted, err = tokens.PurgeExpired(ctx, cutoff, 2)
	if err != nil {
		t.Fatalf("PurgeExpired (empty): %v", err)
	}
	if deleted != 0 {
		t.Errorf("third PurgeExpired deleted %d, want 0", deleted)
	}
	if n := countRows(ctx, t, db, liveWhere, liveLike, cutoff); n != 2 {
		t.Errorf("unexpired rows after draining = %d, want 2 (purging must not revoke a live session)", n)
	}
}

// insertToken writes a refresh row directly, because Store cannot produce an
// expired row that is not the user's only one.
func insertToken(ctx context.Context, t *testing.T, db *DB, jti string, userID uuid.UUID, expiresAt time.Time) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx,
		`INSERT INTO refresh_tokens (jti, user_id, expires_at) VALUES ($1, $2, $3)`,
		jti, pguuid.To(userID), expiresAt); err != nil {
		t.Fatalf("insert refresh token: %v", err)
	}
}

func countRows(ctx context.Context, t *testing.T, db *DB, where string, args ...any) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+where, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}
