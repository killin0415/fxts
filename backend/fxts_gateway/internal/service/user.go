package service

import (
	"context"
	"fxts_gateway/internal/model"
	"uuid"

	"golang.org/x/crypto/bcrypt"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// Users is the account lifecycle: signup, profile reads and updates, password
// changes, and deletion.
type Users struct {
	users userStore
}

func NewUsers(users userStore) *Users {
	return &Users{users: users}
}

// Create signs up a public account. It can only ever produce model.RoleUser;
// admins come from SeedAdmin.
//
// The username, email and password have been checked, and the username normalized to
// lowercase, by the edge before this is called (see internal/handler/validate.go).
// So the first thing this does is the thing only a database can answer: whether the
// name and the address are still free.
func (s *Users) Create(ctx context.Context, req model.CreateUserRequest) (model.UserResponse, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return model.UserResponse{}, err
	}
	id := uuid.NewV7()

	user, err := s.users.Create(ctx, id, req.Username, req.Email, string(hash), model.RoleUser)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return user.Response(), nil
}

// Me returns the account behind an access token. A suspended account is still
// reported, so a client can discover the suspension instead of guessing.
func (s *Users) Me(ctx context.Context, id uuid.UUID) (model.UserResponse, error) {
	user, err := s.users.GetByID(ctx, id)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return user.Response(), nil
}

// Patch applies the allow-listed fields (username, email) and keeps the
// immutable id, so existing tokens stay valid across a rename. Both fields arrive
// checked and normalized by the edge; a nil one means the caller left it alone.
func (s *Users) Patch(ctx context.Context, id uuid.UUID, req model.PatchUserRequest) (model.UserResponse, error) {
	updated, err := s.users.UpdateProfile(ctx, id, req.Username, req.Email)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return updated.Response(), nil
}

// ChangePassword verifies the current password, stores the new hash, and
// revokes the user's refresh token. The issued access token stays valid until
// it expires — see docs/fxts_gateway/AUTH.md.
//
// The new password has already been held to its length by the edge. What only this
// service can answer is whether the caller knows the password they already have.
func (s *Users) ChangePassword(ctx context.Context, id uuid.UUID, current, next string) error {
	user, err := s.activeUser(ctx, id)
	if err != nil {
		return err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(current)); err != nil {
		return ErrInvalidCredentials
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(next), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	return storeErr(s.users.ChangePasswordAndRevoke(ctx, id, user.PasswordHash, string(hash)))
}

// Delete removes the account for good. The refresh token goes with it via
// ON DELETE CASCADE. Suspension does not block this: deletion is the way out of
// a suspended account.
func (s *Users) Delete(ctx context.Context, id uuid.UUID) error {
	if err := s.users.Delete(ctx, id); err != nil {
		return storeErr(err)
	}
	return nil
}

// activeUser loads a row and refuses writes for a suspended account.
func (s *Users) activeUser(ctx context.Context, id uuid.UUID) (model.User, error) {
	user, err := s.users.GetByID(ctx, id)
	if err != nil {
		return model.User{}, storeErr(err)
	}
	if user.Status != model.StatusActive {
		return model.User{}, ErrUserSuspended
	}
	return user, nil
}

// SeedAdmin creates the first admin when none exists. Public signup never
// reaches here. Missing ADMIN_* is a warning, not a startup failure: the
// gateway still serves user accounts without an admin.
//
// The pair arrives already held to the API's own username and password rules, by
// cmd/server through internal/handler.ValidateAdminSeed — and only when there is an
// admin to create, which is why the rules are not applied here: an environment that
// already has admins stays a no-op whatever its environment says.
func SeedAdmin(ctx context.Context, users userStore, username, password string) error {
	if username == "" || password == "" {
		logger.L.Warn("service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded")
		return nil
	}

	count, err := users.CountAdmins(ctx)
	if err != nil {
		return err
	}
	if count > 0 {
		return nil
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	id := uuid.NewV7()

	// An admin has no real mailbox, so the address is derived; the uniqueness
	// index still applies to it.
	if _, err := users.Create(ctx, id, username, username+"@gateway.local", string(hash), model.RoleAdmin); err != nil {
		return storeErr(err)
	}
	logger.L.Info("service: seeded admin account", "username", username)
	return nil
}
