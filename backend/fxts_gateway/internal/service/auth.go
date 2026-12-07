package service

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"fxts_gateway/internal/config"
	"fxts_gateway/internal/model"
	"strings"
	"time"
	"uuid"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// tokenLeeway absorbs clock drift between this service and its clients.
const tokenLeeway = time.Second

// bearerScheme is the only Authorization scheme this service accepts.
const bearerScheme = "Bearer"

// dummyHash lets a login for an unknown username spend the same time as one for
// a known user, so response timing does not reveal which accounts exist.
var dummyHash = func() []byte {
	hash, err := bcrypt.GenerateFromPassword([]byte("timing-equalizer-not-a-password"), bcrypt.DefaultCost)
	if err != nil {
		panic("service: bcrypt is unavailable: " + err.Error())
	}
	return hash
}()

func signToken(claims *model.Claims, key []byte) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(key)
}

// newJTI returns a random 128-bit token identifier as 32 hex chars.
func newJTI() (string, error) {
	b := make([]byte, 16)
	if _, err := crand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func newAccessToken(userID uuid.UUID, scopes []string) (string, error) {
	t := time.Now()
	return signToken(&model.Claims{
		UserID:    userID,
		TokenType: "access",
		Scope:     scopes,
		ExpiresAt: jwt.NewNumericDate(t.Add(config.AccessTokenTTL)),
		IssuedAt:  jwt.NewNumericDate(t),
	}, config.JwtKey)
}

// accessScopes is the scope claim's whole derivation: the role stored in the
// users row, mapped through the scope table. An unknown role is an error rather
// than an empty claim, because signing a token that answers every scoped
// endpoint with 403 would look like a client bug.
func accessScopes(role string) ([]string, error) {
	scopes := model.ScopesForRole(role)
	if scopes == nil {
		return nil, fmt.Errorf("%w: %q", ErrRoleUnknown, role)
	}
	return scopes, nil
}

// newRefreshToken signs a refresh token for an already-chosen jti. Rotation
// needs the signed token before it swaps the stored row.
func newRefreshToken(userID uuid.UUID, jti string) (token string, expiresAt time.Time, err error) {
	t := time.Now()
	expiresAt = t.Add(config.RefreshTokenTTL)
	token, err = signToken(&model.Claims{
		UserID:    userID,
		TokenType: "refresh",
		ID:        jti,
		ExpiresAt: jwt.NewNumericDate(expiresAt),
		IssuedAt:  jwt.NewNumericDate(t),
	}, config.RefreshKey)
	return token, expiresAt, err
}

// parseSignedToken verifies a signature and the required timing claims. Keys are
// per token type, so an access token can never verify as a refresh token.
func parseSignedToken(raw string, key []byte) (*model.Claims, error) {
	claims := &model.Claims{}
	token, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return key, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithLeeway(tokenLeeway))
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrTokenExpired
		}
		return nil, ErrTokenInvalid
	}
	if !token.Valid || claims.ExpiresAt == nil || claims.IssuedAt == nil || claims.UserID == (uuid.UUID{}) {
		return nil, ErrTokenInvalid
	}
	return claims, nil
}

// bearerToken pulls the token out of an "Authorization: Bearer <token>" header.
func bearerToken(header string) (string, error) {
	scheme, rest, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, bearerScheme) || strings.TrimSpace(rest) == "" {
		return "", ErrMissingAuthorization
	}
	return strings.TrimSpace(rest), nil
}

// Auth issues and verifies the access/refresh pair, and owns login, refresh and
// logout. It never touches http.Request.
type Auth struct {
	users  userStore
	tokens tokenStore
}

func NewAuth(users userStore, tokens tokenStore) *Auth {
	return &Auth{users: users, tokens: tokens}
}

// VerifyAccessToken resolves an Authorization header to a user id and the scopes
// its token was signed with. Verification is stateless: no database read. The
// endpoints that need a user's role or live status load the row themselves, which
// is what actually catches a deleted or suspended account — a scope claim is only
// what the token promised at issue time. See docs/adr/fxts_gateway/0004.
func (a *Auth) VerifyAccessToken(header string) (uuid.UUID, []string, error) {
	raw, err := bearerToken(header)
	if err != nil {
		return uuid.UUID{}, nil, err
	}
	claims, err := parseSignedToken(raw, config.JwtKey)
	if err != nil {
		return uuid.UUID{}, nil, err
	}
	if claims.TokenType != "access" {
		return uuid.UUID{}, nil, ErrTokenInvalid
	}
	return claims.UserID, claims.Scope, nil
}

// StreamGrant is what a live stream needs from a token: whose connection this is,
// what it may watch, and when the token stops being true. The last one is the
// reason this exists alongside VerifyAccessToken — a stream outlives the token that
// opened it, so it has to know when to end itself rather than wait for a request
// that will never come.
type StreamGrant struct {
	UserID    uuid.UUID
	Scopes    []string
	ExpiresAt time.Time
}

// VerifyStreamToken resolves an Authorization header for a websocket upgrade. It
// is VerifyAccessToken plus the expiry, and the same stateless read: a stream that
// re-read the users table per message would spend a database round trip on every
// frame for a rule the token already carries.
//
// A suspended user's token still verifies until it expires, exactly as it does for
// every other endpoint (docs/adr/fxts_gateway/0004). The upgrade is where this service checks
// liveness for a stream, because there is no later request to check on.
func (a *Auth) VerifyStreamToken(header string) (StreamGrant, error) {
	raw, err := bearerToken(header)
	if err != nil {
		return StreamGrant{}, err
	}
	claims, err := parseSignedToken(raw, config.JwtKey)
	if err != nil {
		return StreamGrant{}, err
	}
	if claims.TokenType != "access" {
		return StreamGrant{}, ErrTokenInvalid
	}
	return StreamGrant{UserID: claims.UserID, Scopes: claims.Scope, ExpiresAt: claims.ExpiresAt.Time}, nil
}

// Login checks the credentials and issues a fresh pair, evicting whatever
// refresh token the user held before.
//
// The endpoint has already refused an empty username or password
// (internal/handler.ValidateCredential), so every request here is one worth a
// comparison: an unknown username still spends the dummy hash's time, which is what
// keeps a missing account and a wrong password indistinguishable.
func (a *Auth) Login(ctx context.Context, cred model.Credential) (model.TokenPair, error) {
	user, err := a.users.GetByUsername(ctx, strings.ToLower(cred.Username))
	if err != nil {
		err = storeErr(err)
		if errors.Is(err, ErrUserNotFound) {
			_ = bcrypt.CompareHashAndPassword(dummyHash, []byte(cred.Password))
			return model.TokenPair{}, ErrInvalidCredentials
		}
		return model.TokenPair{}, err
	}
	if bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(cred.Password)) != nil {
		return model.TokenPair{}, ErrInvalidCredentials
	}
	if user.Status != model.StatusActive {
		return model.TokenPair{}, ErrUserSuspended
	}
	return a.issue(ctx, user)
}

// Refresh rotates the pair. A presented jti that is not the user's current
// token fails without revoking anything: replay detection is deliberately out
// of scope (see docs/fxts_gateway/TODO.md), but the attempt is logged.
//
// The user's row is read before anything rotates, for two reasons: a suspended
// user must not keep obtaining access tokens, and the scope claim has to come
// from the role as it is now rather than the one that was signed 15 minutes
// ago. A deleted user is answered the same way a stale token is.
func (a *Auth) Refresh(ctx context.Context, refreshToken string) (model.TokenPair, error) {
	claims, err := parseSignedToken(refreshToken, config.RefreshKey)
	if err != nil {
		if errors.Is(err, ErrTokenExpired) {
			return model.TokenPair{}, ErrTokenExpired
		}
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}
	if claims.TokenType != "refresh" || claims.ID == "" {
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}

	user, err := a.users.GetByID(ctx, claims.UserID)
	if err != nil {
		err = storeErr(err)
		if errors.Is(err, ErrUserNotFound) {
			return model.TokenPair{}, ErrRefreshTokenInvalid
		}
		return model.TokenPair{}, err
	}
	if user.Status != model.StatusActive {
		return model.TokenPair{}, ErrUserSuspended
	}
	scopes, err := accessScopes(user.Role)
	if err != nil {
		return model.TokenPair{}, err
	}

	nextJTI, err := newJTI()
	if err != nil {
		return model.TokenPair{}, err
	}
	refresh, expiresAt, err := newRefreshToken(claims.UserID, nextJTI)
	if err != nil {
		return model.TokenPair{}, err
	}

	ok, err := a.tokens.Rotate(ctx, claims.ID, nextJTI, claims.UserID, expiresAt)
	if err != nil {
		return model.TokenPair{}, err
	}
	if !ok {
		logger.L.Warn("auth: stale refresh token presented", "user_id", claims.UserID.String())
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}

	access, err := newAccessToken(claims.UserID, scopes)
	if err != nil {
		return model.TokenPair{}, err
	}
	return tokenPair(access, refresh), nil
}

// Logout drops the presented refresh token. It answers successfully whether or
// not a stored row still matches, so a client can always clean up.
func (a *Auth) Logout(ctx context.Context, refreshToken string) error {
	claims, err := parseSignedToken(refreshToken, config.RefreshKey)
	if err != nil {
		if errors.Is(err, ErrTokenExpired) {
			return ErrTokenExpired
		}
		return ErrRefreshTokenInvalid
	}
	if claims.TokenType != "refresh" || claims.ID == "" {
		return ErrRefreshTokenInvalid
	}
	return a.tokens.DeleteByJTI(ctx, claims.ID)
}

// issue mints a pair and stores the refresh token's jti as the user's only one.
// The access token's scope claim comes from the role on the row it was issued
// for, so nothing else has to know the scope table.
func (a *Auth) issue(ctx context.Context, user model.User) (model.TokenPair, error) {
	scopes, err := accessScopes(user.Role)
	if err != nil {
		return model.TokenPair{}, err
	}
	access, err := newAccessToken(user.ID, scopes)
	if err != nil {
		return model.TokenPair{}, err
	}
	jti, err := newJTI()
	if err != nil {
		return model.TokenPair{}, err
	}
	refresh, expiresAt, err := newRefreshToken(user.ID, jti)
	if err != nil {
		return model.TokenPair{}, err
	}
	if err := a.tokens.Store(ctx, jti, user.ID, expiresAt, user.PasswordHash); err != nil {
		return model.TokenPair{}, storeErr(err)
	}
	return tokenPair(access, refresh), nil
}

func tokenPair(access, refresh string) model.TokenPair {
	return model.TokenPair{
		AccessToken:  access,
		RefreshToken: refresh,
		TokenType:    bearerScheme,
		ExpiresIn:    int(config.AccessTokenTTL.Seconds()),
	}
}
