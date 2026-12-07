package service

import (
	"context"
	"strings"
	"sync"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

// fakeUsers is an in-memory stand-in for the users table, so service tests can
// exercise the rules without a database. It reproduces the two uniqueness rules
// from schema.sql: username unique, lower(email) unique.
type fakeUsers struct {
	tokens  *fakeTokens
	mu      sync.Mutex
	byID    map[uuid.UUID]*model.User
	byUser  map[string]uuid.UUID
	byEmail map[string]uuid.UUID
}

func newFakeUsers() *fakeUsers {
	f := &fakeUsers{
		tokens:  newFakeTokens(),
		byID:    map[uuid.UUID]*model.User{},
		byUser:  map[string]uuid.UUID{},
		byEmail: map[string]uuid.UUID{},
	}
	f.tokens.users = f
	return f
}

func (f *fakeUsers) Create(_ context.Context, id uuid.UUID, username, email, passwordHash, role string) (model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, ok := f.byUser[username]; ok {
		return model.User{}, repo.ErrDuplicateUsername
	}
	if _, ok := f.byEmail[strings.ToLower(email)]; ok {
		return model.User{}, repo.ErrDuplicateEmail
	}

	now := time.Now()
	user := &model.User{
		ID: id, Username: username, Email: email, PasswordHash: passwordHash,
		Role: role, Status: model.StatusActive, CreatedAt: now, UpdatedAt: now,
	}
	f.put(user)
	return *user, nil
}

func (f *fakeUsers) GetByID(_ context.Context, id uuid.UUID) (model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byID[id]
	if !ok {
		return model.User{}, repo.ErrNoUser
	}
	return *user, nil
}

func (f *fakeUsers) GetByUsername(_ context.Context, username string) (model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	id, ok := f.byUser[username]
	if !ok {
		return model.User{}, repo.ErrNoUser
	}
	return *f.byID[id], nil
}

func (f *fakeUsers) UpdateProfile(_ context.Context, id uuid.UUID, namePatch, emailPatch *string) (model.User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byID[id]
	if !ok {
		return model.User{}, repo.ErrNoUser
	}
	if user.Status != model.StatusActive {
		return model.User{}, repo.ErrUserSuspended
	}
	username, email := user.Username, user.Email
	if namePatch != nil {
		username = *namePatch
	}
	if emailPatch != nil {
		email = *emailPatch
	}
	if other, taken := f.byUser[username]; taken && other != id {
		return model.User{}, repo.ErrDuplicateUsername
	}
	if other, taken := f.byEmail[strings.ToLower(email)]; taken && other != id {
		return model.User{}, repo.ErrDuplicateEmail
	}

	delete(f.byUser, user.Username)
	delete(f.byEmail, strings.ToLower(user.Email))
	user.Username = username
	user.Email = email
	user.UpdatedAt = time.Now()
	f.put(user)
	return *user, nil
}

func (f *fakeUsers) ChangePasswordAndRevoke(ctx context.Context, id uuid.UUID, expectedHash, passwordHash string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byID[id]
	if !ok {
		return repo.ErrNoUser
	}
	if user.PasswordHash != expectedHash {
		return repo.ErrCredentialChanged
	}
	if user.Status != model.StatusActive {
		return repo.ErrUserSuspended
	}
	if err := f.tokens.DeleteByUser(ctx, id); err != nil {
		return err
	}
	user.PasswordHash = passwordHash
	user.UpdatedAt = time.Now()
	return nil
}

func (f *fakeUsers) Delete(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byID[id]
	if !ok {
		return repo.ErrNoUser
	}
	delete(f.byUser, user.Username)
	delete(f.byEmail, strings.ToLower(user.Email))
	delete(f.byID, id)
	return nil
}

// setStatus stands in for the admin tooling that schema.sql allows but this
// release exposes no endpoint for.
func (f *fakeUsers) setStatus(id uuid.UUID, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[id].Status = status
}

// setRole is the same for role: demotion is a database change today, and the
// scope tests need to make one.
func (f *fakeUsers) setRole(id uuid.UUID, role string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[id].Role = role
}

func (f *fakeUsers) CountAdmins(_ context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	n := 0
	for _, user := range f.byID {
		if user.Role == model.RoleAdmin {
			n++
		}
	}
	return n, nil
}

func (f *fakeUsers) put(user *model.User) {
	f.byID[user.ID] = user
	f.byUser[user.Username] = user.ID
	f.byEmail[strings.ToLower(user.Email)] = user.ID
}

// fakeTokens mirrors the one-row-per-user rule of the refresh_tokens table,
// including the conditional swap that makes rotation atomic.
type fakeTokens struct {
	users     *fakeUsers
	mu        sync.Mutex
	stored    map[string]tokenRow
	byUser    map[uuid.UUID]string
	rotates   int
	deleteErr error
}

type tokenRow struct {
	jti       string
	userID    uuid.UUID
	expiresAt time.Time
}

func newFakeTokens() *fakeTokens {
	return &fakeTokens{stored: map[string]tokenRow{}, byUser: map[uuid.UUID]string{}}
}

func (t *fakeTokens) Store(_ context.Context, jti string, userID uuid.UUID, expiresAt time.Time, verifiedHash string) error {
	if t.users != nil {
		t.users.mu.Lock()
		defer t.users.mu.Unlock()
		u := t.users.byID[userID]
		if u == nil || u.PasswordHash != verifiedHash || u.Status != model.StatusActive {
			return repo.ErrCredentialChanged
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if old, ok := t.byUser[userID]; ok {
		delete(t.stored, old)
	}
	t.stored[jti] = tokenRow{jti: jti, userID: userID, expiresAt: expiresAt}
	t.byUser[userID] = jti
	return nil
}

func (t *fakeTokens) Rotate(_ context.Context, presentedJTI, nextJTI string, userID uuid.UUID, expiresAt time.Time) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.rotates++
	row, ok := t.stored[presentedJTI]
	if !ok || row.userID != userID {
		return false, nil
	}
	delete(t.stored, presentedJTI)
	t.stored[nextJTI] = tokenRow{jti: nextJTI, userID: userID, expiresAt: expiresAt}
	t.byUser[userID] = nextJTI
	return true, nil
}

func (t *fakeTokens) DeleteByJTI(_ context.Context, jti string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if row, ok := t.stored[jti]; ok {
		delete(t.byUser, row.userID)
	}
	delete(t.stored, jti)
	return nil
}

func (t *fakeTokens) DeleteByUser(_ context.Context, userID uuid.UUID) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.deleteErr != nil {
		return t.deleteErr
	}
	if jti, ok := t.byUser[userID]; ok {
		delete(t.stored, jti)
		delete(t.byUser, userID)
	}
	return nil
}

// current reports the jti a user holds right now.
func (t *fakeTokens) current(userID uuid.UUID) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.byUser[userID]
}
