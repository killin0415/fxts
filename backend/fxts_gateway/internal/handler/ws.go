package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
	"net/http"
	"strings"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// wsReadLimit caps an inbound frame. Neither stream accepts anything from a
// client, so a frame of any size is either a mistake or an attempt to make this
// process hold what the peer sent; the library closes the connection at 1009 when
// the limit is crossed, which is the right answer to both.
const wsReadLimit = 4096

// wsWriteTimeout bounds one frame write. A connection that cannot take a frame
// within this is dead rather than slow: the queue in front of it is what absorbs a
// slow one, so the only thing a long write can mean is a socket nobody is reading
// at the other end.
const wsWriteTimeout = 5 * time.Second

// StreamService is what the stream handlers need from internal/service beyond a
// token check: the accounts a trade stream may show. The caller's live status comes
// from UserService, which the handler already holds.
type StreamService interface {
	OwnedIDs(ctx context.Context, userID uuid.UUID) ([]string, error)
}

// WSHandler serves GET /ws/trades and GET /ws/quotes. It owns the socket — the
// upgrade, the pings, the close codes and when a connection ends — and delegates
// who sees what to internal/stream, which owns the fan-out.
//
// The token arrives in the Authorization header of the upgrade request and nowhere
// else: these endpoints have no body, no query parameter carrying a secret, and no
// first-frame handshake. A token in a URL ends up in access logs, and a caller that
// cannot set a header on an upgrade cannot be authenticated. A browser cannot set
// that header on a websocket at all, which is why these endpoints serve services
// rather than pages.
type WSHandler struct {
	auth     AuthService
	users    UserService
	accounts StreamService
	hub      *stream.Hub
	// pingInterval is how often the socket is probed. A peer that never pongs is
	// gone, and a stream slot held by a client that vanished without sending a
	// close frame is a slot nobody can use.
	pingInterval time.Duration
}

func NewWSHandler(auth AuthService, users UserService, accounts StreamService, hub *stream.Hub, pingInterval time.Duration) *WSHandler {
	return &WSHandler{auth: auth, users: users, accounts: accounts, hub: hub, pingInterval: pingInterval}
}

// Trades is GET /ws/trades: the caller's own order events, for as long as the token
// that opened it is true. The scope is orders:read — the same one GET /orders asks
// for, because this is the same information delivered rather than polled.
//
// Which accounts to show is read once, here. Nothing can unbind an account today, so
// the set cannot go stale while the connection lives, and reading it once is what
// keeps a busy topic from costing a database query per event. A user with no
// accounts connects and streams nothing: that is the honest answer about a user with
// nothing of theirs in the topic, not an error.
func (h *WSHandler) Trades(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r, model.ScopeOrdersRead)
	if !ok {
		return
	}
	// Checked before the ownership read, which costs a database query: a request
	// that is not an upgrade cannot become a stream, so it should not spend one.
	// It comes after the token check on purpose — an anonymous GET is refused for
	// having no token rather than told what this endpoint expects.
	if !requireUpgrade(w, r) {
		return
	}

	accountIDs, err := h.accounts.OwnedIDs(r.Context(), grant.UserID)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}

	sc, ws, ok := h.open(w, r, func() (*stream.Conn, error) {
		return h.hub.OpenTrades(grant.UserID, accountIDs)
	})
	if !ok {
		return
	}
	logger.L.Info("stream: trade connection opened",
		"user_id", grant.UserID.String(), "accounts", len(accountIDs),
		"expires", grant.ExpiresAt.UTC().Format(time.RFC3339))
	h.serve(ws, sc, grant.ExpiresAt)
}

// Quotes is GET /ws/quotes: every batch, to everyone. A quote belongs to nobody, so
// there is nothing to scope — but the endpoint still requires a valid access token,
// because an anonymous broadcast is a free firehose anyone can point at a market.
func (h *WSHandler) Quotes(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r, "")
	if !ok {
		return
	}
	if !requireUpgrade(w, r) {
		return
	}

	var snapshot model.SnapshotFrame
	sc, ws, ok := h.open(w, r, func() (*stream.Conn, error) {
		c, frame, err := h.hub.OpenQuoteSnapshot(grant.UserID)
		snapshot = frame
		return c, err
	})
	if !ok {
		return
	}

	// A live frame may already be queued by the time the upgrade finishes.
	// Write the snapshot outside that queue so it cannot be overtaken or evicted.
	data, err := json.Marshal(snapshot)
	if err != nil || writeFrame(r.Context(), ws, data) != nil {
		ws.CloseNow()
		h.hub.Close(sc)
		return
	}
	logger.L.Info("stream: quote connection opened",
		"user_id", grant.UserID.String(), "expires", grant.ExpiresAt.UTC().Format(time.RFC3339))
	h.serve(ws, sc, grant.ExpiresAt)
}

// authenticate resolves the upgrade's token and checks liveness. A stream has no
// later request to re-check on, so the upgrade is where a suspended or deleted user
// is noticed; a connection opened before a suspension stays open, because the grant
// it was opened with is still what that token holds (docs/adr/fxts_gateway/0004).
//
// want is empty for a stream that checks no scope.
func (h *WSHandler) authenticate(w http.ResponseWriter, r *http.Request, want string) (service.StreamGrant, bool) {
	grant, err := h.auth.VerifyStreamToken(r.Header.Get("Authorization"))
	if err != nil {
		respondServiceErr(w, r, err)
		return service.StreamGrant{}, false
	}
	if want != "" && !model.HasScope(grant.Scopes, want) {
		respondServiceErr(w, r, service.ErrScopeMissing)
		return service.StreamGrant{}, false
	}

	me, err := h.users.Me(r.Context(), grant.UserID)
	if err != nil {
		respondServiceErr(w, r, err)
		return service.StreamGrant{}, false
	}
	if me.Status != model.StatusActive {
		respondServiceErr(w, r, service.ErrUserSuspended)
		return service.StreamGrant{}, false
	}
	return grant, true
}

// requireUpgrade answers the request-shape failure both endpoints share: a GET that
// is not an upgrade reaches this handler because the route is a GET, and what it
// lacks is the upgrade itself. Saying so as a status the caller can read is worth
// more than upgrading a socket that has nothing to say.
func requireUpgrade(w http.ResponseWriter, r *http.Request) bool {
	if isUpgrade(r) {
		return true
	}
	respondError(w, http.StatusBadRequest, "websocket_upgrade_required",
		"this endpoint is a websocket: send an upgrade request with Upgrade: websocket")
	return false
}

// open registers a connection with the hub and then upgrades the socket, in that
// order. A hub that is full or leaving is an HTTP status a caller can read and
// retry, which is worth more than a 101 followed by a close frame; and a refusal
// here has to give the slot back, because the hub counted it before the socket
// existed.
func (h *WSHandler) open(w http.ResponseWriter, r *http.Request, register func() (*stream.Conn, error)) (*stream.Conn, *websocket.Conn, bool) {
	sc, err := register()
	if err != nil {
		respondServiceErr(w, r, err)
		return nil, nil, false
	}

	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		// The library has already written its own failure body. The slot was
		// ours to keep only until the upgrade failed.
		h.hub.Close(sc)
		logger.L.Warn("stream: upgrade refused", "stream", sc.Stream(), "error", err.Error())
		return nil, nil, false
	}
	ws.SetReadLimit(wsReadLimit)
	return sc, ws, true
}

// streamEnd says why a loop stopped. An empty reason means the other loop ended the
// connection, and this one only stopped because it was told to.
type streamEnd struct {
	reason string
	err    error
}

// serve runs the two halves of a connection: one goroutine writes frames, probes the
// peer and ends the socket; the loop here reads and discards whatever the peer sends.
// It returns once both are done, which is how the disconnect line reports the reason
// the connection really ended instead of the one this function guessed.
func (h *WSHandler) serve(ws *websocket.Conn, sc *stream.Conn, expiresAt time.Time) {
	defer h.hub.Close(sc)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wrote := make(chan streamEnd, 1)
	go func() {
		end := h.writeLoop(ctx, ws, sc, expiresAt)
		ws.CloseNow() // also wake the reader if a probe/write failed
		wrote <- end
	}()

	read := h.readLoop(ctx, ws)
	cancel()
	written := <-wrote

	end := read
	if written.reason != "" {
		end = written
	}
	logger.L.Info("stream: connection closed",
		"stream", sc.Stream(), "user_id", sc.UserID().String(),
		"reason", end.reason, "dropped", sc.Dropped())
	if end.err != nil {
		logger.L.Debug("stream: connection ended with an error",
			"stream", sc.Stream(), "reason", end.reason, "error", end.err.Error())
	}
}

// writeLoop is the only thing that writes to the socket, so the ping and the frames
// cannot interleave in a way that makes a pong ambiguous.
func (h *WSHandler) writeLoop(ctx context.Context, ws *websocket.Conn, sc *stream.Conn, expiresAt time.Time) streamEnd {
	expiry := time.NewTimer(time.Until(expiresAt))
	defer expiry.Stop()

	// A zero interval means no probe at all: a stream that is never asked whether
	// its peer is still there ends when the peer says so, or when the process does.
	var pingC <-chan time.Time
	if h.pingInterval > 0 {
		ping := time.NewTicker(h.pingInterval)
		defer ping.Stop()
		pingC = ping.C
	}

	for {
		select {
		case data := <-sc.Queue():
			if err := writeFrame(ctx, ws, data); err != nil {
				return streamEnd{reason: "write_failed", err: err}
			}
		case <-pingC:
			// Ping waits for the pong, so this is both the probe and the wait: a
			// peer that has not answered within one interval is not there.
			pongCtx, cancel := context.WithTimeout(ctx, h.pingInterval)
			err := ws.Ping(pongCtx)
			cancel()
			if err != nil {
				return streamEnd{reason: "pong_not_received", err: err}
			}
		case <-expiry.C:
			// The token that authorized this stream is gone. What is already queued
			// goes out first: a client should not be told its token expired before
			// the events that were promised to it while it was valid. The drain is
			// bounded by the queue's own size, because a busy topic could otherwise
			// keep handing this connection frames and hold it open past its token.
			h.hub.Send(sc, model.StatusFrame{
				Type: model.FrameStatus, Reason: model.ReasonTokenExpired, Stream: sc.Stream(),
			})
			h.flush(ctx, ws, sc)
			_ = ws.Close(websocket.StatusNormalClosure, "the token that opened this stream has expired")
			return streamEnd{reason: model.ReasonTokenExpired}
		case <-sc.Done():
			// Close does the close handshake, so this waits for the peer to answer
			// its close frame rather than vanishing. The drain window is what bounds
			// that: a peer that answers nothing is left to the deadline.
			_ = ws.Close(websocket.StatusGoingAway, "the gateway is shutting down")
			return streamEnd{reason: "gateway_shutdown"}
		case <-ctx.Done():
			return streamEnd{}
		}
	}
}

// flush writes what is already waiting for a connection, without waiting for more.
func (h *WSHandler) flush(ctx context.Context, ws *websocket.Conn, sc *stream.Conn) {
	for i, max := 0, cap(sc.Queue()); i < max; i++ {
		select {
		case data := <-sc.Queue():
			if err := writeFrame(ctx, ws, data); err != nil {
				return
			}
		default:
			return
		}
	}
}

// readLoop discards everything the peer sends. Both streams are one-way, so an
// inbound frame is either a client misunderstanding that or someone testing what
// this process does with unbounded input; neither is worth a response, and the read
// limit turns the second into a closed connection. The loop only ends when the peer
// goes away or this process asks it to.
func (h *WSHandler) readLoop(ctx context.Context, ws *websocket.Conn) streamEnd {
	for {
		if _, _, err := ws.Read(ctx); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return streamEnd{}
			}
			if code := websocket.CloseStatus(err); code == websocket.StatusMessageTooBig {
				return streamEnd{reason: "inbound_frame_too_large", err: err}
			}
			return streamEnd{reason: "client_closed", err: err}
		}
	}
}

// isUpgrade reports whether a request actually asks for an upgrade. The library
// answers one that does not with a plain-text status of its own; checking the two
// headers here keeps the refusal inside this service's envelope, which is what every
// other endpoint answers a mistake with. The mux already refuses a method that is not
// GET, so only the headers are left to ask about.
func isUpgrade(r *http.Request) bool {
	return headerHasToken(r.Header.Get("Upgrade"), "websocket") &&
		headerHasToken(r.Header.Get("Connection"), "upgrade")
}

func headerHasToken(value, want string) bool {
	for _, token := range strings.Split(value, ",") {
		if strings.EqualFold(strings.TrimSpace(token), want) {
			return true
		}
	}
	return false
}

// writeFrame writes one encoded frame under its own deadline.
func writeFrame(ctx context.Context, ws *websocket.Conn, data []byte) error {
	writeCtx, cancel := context.WithTimeout(ctx, wsWriteTimeout)
	defer cancel()
	return ws.Write(writeCtx, websocket.MessageText, data)
}
