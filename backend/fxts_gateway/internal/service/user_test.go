package service

import (
	"context"
	"testing"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"

	"golang.org/x/crypto/bcrypt"
)

func TestCreate(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()

	// The endpoint hands this the username it already normalized, so what is stored
	// is what it was given (internal/handler/validate.go owns the casing rule).
	created, err := NewUsers(users).Create(ctx, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "Alice@Example.com",
	})
	mustNotErr(t, err)

	if created.Username != "alice" {
		t.Errorf("username = %q, want alice as the edge handed it over", created.Username)
	}
	if created.Email != "Alice@Example.com" {
		t.Errorf("email = %q, want the address as given", created.Email)
	}
	if created.Role != model.RoleUser {
		t.Errorf("role = %q, want %q", created.Role, model.RoleUser)
	}
	if created.Status != model.StatusActive {
		t.Errorf("status = %q, want %q", created.Status, model.StatusActive)
	}
	if created.ID == (uuid.UUID{}) {
		t.Error("id is zero")
	}
	if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Error("timestamps not set")
	}

	stored, err := users.GetByID(ctx, created.ID)
	mustNotErr(t, err)
	if stored.PasswordHash == "correct horse battery" {
		t.Error("password stored in plaintext")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(stored.PasswordHash), []byte("correct horse battery")); err != nil {
		t.Errorf("stored hash does not match the password: %v", err)
	}

	// ids are immutable and unique
	other, err := NewUsers(users).Create(ctx, model.CreateUserRequest{
		Username: "bob", Password: "correct horse battery", Email: "bob@example.com",
	})
	mustNotErr(t, err)
	if other.ID == created.ID {
		t.Error("two accounts share an id")
	}
}

func TestCreateRejectsDuplicates(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()
	first := model.CreateUserRequest{Username: "alice", Password: "correct horse battery", Email: "alice@example.com"}

	mustCreate(t, users, first)

	if _, err := NewUsers(users).Create(ctx, model.CreateUserRequest{
		Username: "alice", Password: "another password 1", Email: "other@example.com",
	}); !is(err, ErrDuplicateUsername) {
		t.Errorf("duplicate username = %v, want ErrDuplicateUsername", err)
	}
	if _, err := NewUsers(users).Create(ctx, model.CreateUserRequest{
		Username: "bob", Password: "another password 1", Email: "ALICE@example.com",
	}); !is(err, ErrDuplicateEmail) {
		t.Errorf("duplicate email (other case) = %v, want ErrDuplicateEmail", err)
	}
}

func TestMe(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()

	created := mustCreateResponse(t, users, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})

	me, err := NewUsers(users).Me(ctx, created.ID)
	mustNotErr(t, err)
	if me != created {
		t.Errorf("Me = %+v, want %+v", me, created)
	}

	// A suspended account is still readable: that is how a client finds out why
	// its writes are failing.
	users.setStatus(created.ID, model.StatusSuspended)
	me, err = NewUsers(users).Me(ctx, created.ID)
	mustNotErr(t, err)
	if me.Status != model.StatusSuspended {
		t.Errorf("status = %q, want %q", me.Status, model.StatusSuspended)
	}

	if _, err := NewUsers(users).Me(ctx, uuid.New()); !is(err, ErrUserNotFound) {
		t.Errorf("Me(unknown id) = %v, want ErrUserNotFound", err)
	}
}

func TestPatch(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()
	accounts := NewUsers(users)

	created := mustCreateResponse(t, users, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})
	mustCreate(t, users, model.CreateUserRequest{Username: "taken", Password: "correct horse battery", Email: "taken@example.com"})

	renamed, err := accounts.Patch(ctx, created.ID, model.PatchUserRequest{Username: ptr("bob")})
	mustNotErr(t, err)
	if renamed.Username != "bob" {
		t.Errorf("username = %q, want the name the edge handed over", renamed.Username)
	}
	if renamed.ID != created.ID {
		t.Errorf("id = %v, want the immutable %v", renamed.ID, created.ID)
	}
	if renamed.Email != created.Email {
		t.Errorf("email = %q, want the untouched %q", renamed.Email, created.Email)
	}
	if !renamed.CreatedAt.Equal(created.CreatedAt) {
		t.Errorf("created_at = %v, want the original %v", renamed.CreatedAt, created.CreatedAt)
	}

	// Login and tokens keep working under the new name because they key on the id.
	if _, err := users.GetByUsername(ctx, "bob"); err != nil {
		t.Errorf("GetByUsername(bob) = %v, want found", err)
	}
	if _, err := users.GetByUsername(ctx, "alice"); !is(err, repo.ErrNoUser) {
		t.Errorf("GetByUsername(alice) = %v, want the old name gone", err)
	}

	renamed, err = accounts.Patch(ctx, created.ID, model.PatchUserRequest{Email: ptr("New@Example.com")})
	mustNotErr(t, err)
	if renamed.Email != "New@Example.com" || renamed.Username != "bob" {
		t.Errorf("Patch(email) = %+v", renamed)
	}

	if _, err := accounts.Patch(ctx, created.ID, model.PatchUserRequest{Username: ptr("taken")}); !is(err, ErrDuplicateUsername) {
		t.Errorf("Patch to a taken username = %v, want ErrDuplicateUsername", err)
	}
	if _, err := accounts.Patch(ctx, created.ID, model.PatchUserRequest{Email: ptr("taken@example.com")}); !is(err, ErrDuplicateEmail) {
		t.Errorf("Patch to a taken email = %v, want ErrDuplicateEmail", err)
	}
	users.setStatus(created.ID, model.StatusSuspended)
	if _, err := accounts.Patch(ctx, created.ID, model.PatchUserRequest{Email: ptr("whoever@example.com")}); !is(err, ErrUserSuspended) {
		t.Errorf("Patch while suspended = %v, want ErrUserSuspended", err)
	}
}

func TestChangePassword(t *testing.T) {
	users := newFakeUsers()
	tokens := users.tokens
	ctx := context.Background()
	accounts := NewUsers(users)

	created := mustCreateResponse(t, users, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})
	auth := NewAuth(users, tokens)
	pair, err := auth.Login(ctx, model.Credential{Username: "alice", Password: "correct horse battery"})
	mustNotErr(t, err)

	// A wrong current password is refused by comparison, not by anything the
	// request says about itself: the endpoint has already held the new password to
	// its length (internal/handler/validate.go), so what is left to decide here is
	// whether the caller knows the one they already have.
	if err := accounts.ChangePassword(ctx, created.ID, "nope nope nope", "short"); !is(err, ErrInvalidCredentials) {
		t.Errorf("wrong current password = %v, want ErrInvalidCredentials", err)
	}

	mustNotErr(t, accounts.ChangePassword(ctx, created.ID, "correct horse battery", "brand new password"))

	stored, err := users.GetByID(ctx, created.ID)
	mustNotErr(t, err)
	if err := bcrypt.CompareHashAndPassword([]byte(stored.PasswordHash), []byte("brand new password")); err != nil {
		t.Errorf("new password not stored: %v", err)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(stored.PasswordHash), []byte("correct horse battery")); err == nil {
		t.Error("the old password still verifies")
	}

	// The refresh token is revoked; the issued access token is deliberately not.
	if tokens.current(created.ID) != "" {
		t.Error("refresh token survived a password change")
	}
	if _, err := auth.Refresh(ctx, pair.RefreshToken); !is(err, ErrRefreshTokenInvalid) {
		t.Errorf("Refresh after a password change = %v, want ErrRefreshTokenInvalid", err)
	}

	if err := accounts.ChangePassword(ctx, uuid.New(), "brand new password", "another password 1"); !is(err, ErrUserNotFound) {
		t.Errorf("ChangePassword(unknown id) = %v, want ErrUserNotFound", err)
	}

	users.setStatus(created.ID, model.StatusSuspended)
	if err := accounts.ChangePassword(ctx, created.ID, "brand new password", "another password 1"); !is(err, ErrUserSuspended) {
		t.Errorf("ChangePassword while suspended = %v, want ErrUserSuspended", err)
	}
}

func TestDelete(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()
	accounts := NewUsers(users)

	created := mustCreateResponse(t, users, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})

	mustNotErr(t, accounts.Delete(ctx, created.ID))
	if _, err := accounts.Me(ctx, created.ID); !is(err, ErrUserNotFound) {
		t.Errorf("Me after delete = %v, want ErrUserNotFound", err)
	}
	if err := accounts.Delete(ctx, created.ID); !is(err, ErrUserNotFound) {
		t.Errorf("second Delete = %v, want ErrUserNotFound", err)
	}

	// Deletion is the way out of a suspended account, so suspension must not block it.
	suspended := mustCreateResponse(t, users, model.CreateUserRequest{
		Username: "bob", Password: "correct horse battery", Email: "bob@example.com",
	})
	users.setStatus(suspended.ID, model.StatusSuspended)
	mustNotErr(t, accounts.Delete(ctx, suspended.ID))
}

func TestSeedAdmin(t *testing.T) {
	users := newFakeUsers()
	ctx := context.Background()

	mustNotErr(t, SeedAdmin(ctx, users, "rootadmin", "admin-password-1"))

	admin, err := users.GetByUsername(ctx, "rootadmin")
	mustNotErr(t, err)
	if admin.Role != model.RoleAdmin {
		t.Errorf("role = %q, want %q", admin.Role, model.RoleAdmin)
	}
	if admin.Status != model.StatusActive {
		t.Errorf("status = %q, want %q", admin.Status, model.StatusActive)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(admin.PasswordHash), []byte("admin-password-1")); err != nil {
		t.Errorf("admin password not stored: %v", err)
	}

	// Seeding is a no-op once an admin exists, even with different credentials.
	mustNotErr(t, SeedAdmin(ctx, users, "somebodyelse", "admin-password-2"))
	if _, err := users.GetByUsername(ctx, "somebodyelse"); !is(err, repo.ErrNoUser) {
		t.Errorf("second SeedAdmin = %v, want no new account", err)
	}
	if count, err := users.CountAdmins(ctx); err != nil || count != 1 {
		t.Errorf("CountAdmins = %d, %v, want 1", count, err)
	}
}

func TestSeedAdminWithoutCredentials(t *testing.T) {
	users := newFakeUsers()

	// Missing ADMIN_* warns and carries on: the gateway still serves users.
	mustNotErr(t, SeedAdmin(context.Background(), users, "", "admin-password-1"))
	mustNotErr(t, SeedAdmin(context.Background(), users, "rootadmin", ""))
	if count, err := users.CountAdmins(context.Background()); err != nil || count != 0 {
		t.Errorf("CountAdmins = %d, %v, want 0", count, err)
	}
}

func ptr[T any](v T) *T { return &v }

func mustCreate(t *testing.T, users *fakeUsers, req model.CreateUserRequest) {
	t.Helper()
	_, err := NewUsers(users).Create(context.Background(), req)
	mustNotErr(t, err)
}

func mustCreateResponse(t *testing.T, users *fakeUsers, req model.CreateUserRequest) model.UserResponse {
	t.Helper()
	created, err := NewUsers(users).Create(context.Background(), req)
	mustNotErr(t, err)
	return created
}

type editedBeforePatch struct{ *fakeUsers }

func (s editedBeforePatch) UpdateProfile(ctx context.Context, id uuid.UUID, username, email *string) (model.User, error) {
	if _, err := s.fakeUsers.UpdateProfile(ctx, id, nil, ptr("independent@example.com")); err != nil {
		return model.User{}, err
	}
	return s.fakeUsers.UpdateProfile(ctx, id, username, email)
}

func TestPatchPreservesDisjointEdit(t *testing.T) {
	f := newFakeUsers()
	ctx := context.Background()
	row, err := f.Create(ctx, uuid.New(), "old", "initial@example.com", "hash", model.RoleUser)
	mustNotErr(t, err)
	out, err := NewUsers(editedBeforePatch{f}).Patch(ctx, row.ID, model.PatchUserRequest{Username: ptr("new")})
	mustNotErr(t, err)
	if out.Email != "independent@example.com" {
		t.Errorf("independent email edit was overwritten")
	}
}

func TestPasswordChangeRollsBackIfRevocationFails(t *testing.T) {
	ctx := context.Background()
	u := newFakeUsers()
	tokens := u.tokens
	s := NewUsers(u)
	row, err := s.Create(ctx, model.CreateUserRequest{Username: "alice", Email: "alice@example.com", Password: "original value"})
	mustNotErr(t, err)
	before, err := u.GetByID(ctx, row.ID)
	mustNotErr(t, err)
	tokens.deleteErr = context.Canceled
	err = s.ChangePassword(ctx, row.ID, "original value", "another value")
	if err == nil {
		t.Fatal("failed revocation reported success")
	}
	after, err := u.GetByID(ctx, row.ID)
	mustNotErr(t, err)
	if before.PasswordHash != after.PasswordHash {
		t.Error("password changed on failed revocation")
	}
}
