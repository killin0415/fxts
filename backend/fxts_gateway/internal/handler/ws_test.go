package handler

import (
	"bufio"
	"context"
	"encoding/json"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

// wsUser is the caller every stream test dials as and wsAccount the account it owns.
// wsOtherAccount belongs to somebody else: the trade stream's whole promise is that it
// never appears on this connection.
var (
	wsUser         = uuid.MustParse("11111111-1111-1111-1111-111111111111")
	wsAccount      = "22222222-2222-2222-2222-222222222222"
	wsOtherAccount = "33333333-3333-3333-3333-333333333333"
)

const (
	testTradesTopic = "fx.trades"
	testQuotesTopic = "fx.quotes"
	// wsReadTimeout bounds one frame read in a test. A frame that does not arrive is
	// a broken stream, and a test that waits forever for one is worse than one that
	// fails.
	wsFrameTimeout = 2 * time.Second
)

// streamAPI builds the router with an active user whose only account is wsAccount —
// what an upgrade needs before it can be refused for a more interesting reason than
// "no such user".
func streamAPI(t *testing.T, limits stream.Limits, scopes []string) *api {
	t.Helper()

	a := newAPI(
		&stubAuth{userID: wsUser, scopes: scopes},
		&stubUsers{me: model.UserResponse{ID: wsUser, Status: model.StatusActive}},
	)
	a.accounts.owned = []string{wsAccount}
	a.hub = stream.NewHub(limits)
	return a
}

// streamLimits is the hub's bounds for a stream test: the freshness window is short
// enough that a test can prove a price aged out of the snapshot.
func streamLimits() stream.Limits {
	limits := wsLimits()
	limits.QuoteMaxAge = 100 * time.Millisecond
	return limits
}

// serveAPI starts the router on a real port. A stream needs a real socket: the
// upgrade, the ping and the close frame are the parts of these endpoints no
// ResponseRecorder can be asked about.
func serveAPI(t *testing.T, a *api) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(a.router())
	t.Cleanup(srv.Close)
	return srv
}

// dial opens a stream, or reports the refusal as the status-and-envelope answer it
// must be. A stream that opens answers with a connection and no response: the 101 is
// a handshake detail, not something a caller of these endpoints is told about. The
// token is not a real one — the handler's rules about what a grant allows are what
// these tests are about, and stubAuth answers the grant itself.
func dial(t *testing.T, srv *httptest.Server, path, token string) (*websocket.Conn, *http.Response) {
	t.Helper()

	header := http.Header{}
	if token != "" {
		header.Set("Authorization", "Bearer "+token)
	}
	conn, resp, err := websocket.Dial(context.Background(), srv.URL+path, &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		if resp == nil {
			t.Fatalf("dial %s: %v", path, err)
		}
		return nil, resp
	}
	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "test finished") })
	return conn, nil
}

// mustDial fails the test outright if the upgrade was refused, so a test about frames
// is not also a test about why it could not get one.
func mustDial(t *testing.T, srv *httptest.Server, path, token string) *websocket.Conn {
	t.Helper()

	conn, resp := dial(t, srv, path, token)
	if conn == nil {
		t.Fatalf("the upgrade was refused: %d %q", resp.StatusCode, responseBody(t, resp).Error.Code)
	}
	return conn
}

// responseBody reads the body of a refused upgrade. It closes the body, which is what
// lets a dial that failed be finished with rather than left half-read.
func responseBody(t *testing.T, resp *http.Response) envelope {
	t.Helper()
	if resp.Body == nil {
		t.Fatalf("a refused upgrade answered with no body")
	}
	defer resp.Body.Close()

	var body envelope
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("a refused upgrade did not answer with the error envelope: %v", err)
	}
	return body
}

// readFrame reads the next frame and decodes it.
func readFrame(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), wsFrameTimeout)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var frame map[string]any
	if err := json.Unmarshal(data, &frame); err != nil {
		t.Fatalf("frame is not JSON: %v (%s)", err, data)
	}
	return frame
}

// nothingArrives reports whether a connection has no frame waiting within a short
// window. It is how these tests assert that something was not sent: the leak a stream
// can have is an extra frame, not a missing one.
func nothingArrives(t *testing.T, conn *websocket.Conn) bool {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, _, err := conn.Read(ctx)
	return err != nil
}

// publish hands the hub one broker Job, as a consumer would.
func publish(t *testing.T, hub *stream.Hub, topic string, values ...string) {
	t.Helper()

	msgs := make([]broker.Message, 0, len(values))
	for _, v := range values {
		msgs = append(msgs, broker.Message{Topic: topic, Value: []byte(v)})
	}
	job := broker.Job{Topic: topic, Msgs: msgs, Commit: func() error { return nil }}

	handler := hub.Trades
	if topic == testQuotesTopic {
		handler = hub.Quotes
	}
	if err := handler(context.Background(), job); err != nil {
		t.Fatalf("publish to %s: %v", topic, err)
	}
}

// wireEvent is one fx.trades message as fxts_trading writes it: uppercase enums, the
// wire's own idempotency key, and nanoseconds.
type wireEvent struct {
	CommandID   uuid.UUID
	AccountID   string
	CommandType string
	Status      string
	At          time.Time
	ErrorCode   string
	Text        string
	Data        string
}

func (w wireEvent) json() string {
	fields := []string{
		`"schema_version":1`,
		`"command_id":` + strconv.Quote(w.CommandID.String()),
		`"command_type":` + strconv.Quote(w.CommandType),
		`"source":"API"`,
		`"account_id":` + strconv.Quote(w.AccountID),
		`"timestamp":` + strconv.FormatInt(w.At.UnixNano(), 10),
		`"status":` + strconv.Quote(w.Status),
	}
	if w.ErrorCode != "" {
		fields = append(fields, `"error_code":`+strconv.Quote(w.ErrorCode))
	}
	if w.Text != "" {
		fields = append(fields, `"error":`+strconv.Quote(w.Text))
	}
	if w.Data != "" {
		fields = append(fields, `"data":`+w.Data)
	}
	return "{" + joinFields(fields) + "}"
}

func joinFields(fields []string) string {
	out := ""
	for i, f := range fields {
		if i > 0 {
			out += ","
		}
		out += f
	}
	return out
}

const placeOrderData = `{"order_id":"o-1","symbol":"EURUSD","side":"BUY","amount":10,` +
	`"order_quote":"1.0850000000","margin":"108.5000000000"}`

// TestUpgradeRefusals covers every reason an upgrade is answered with a status instead
// of a stream: no token, an expired one, no scope the endpoint needs, a suspended
// caller, and a hub with no room. Every one is a plain JSON failure, because a 101 that
// then streams nothing is the worse answer — and none of these belongs inside a socket.
func TestUpgradeRefusals(t *testing.T) {
	tests := []struct {
		name     string
		path     string
		token    string
		scopes   []string
		wantCode int
		wantErr  string
		// wantRetry is the two ceilings, which are this process being full rather
		// than the caller being wrong: they carry a Retry-After, and a status that
		// can be retried with no hint of when is a client hammering the door.
		wantRetry bool
		// adjust is what makes this case the one it names: a stub answer or a lower
		// hub limit, and nothing else about the router.
		adjust func(*api)
	}{
		{
			name:     "no token at all on the trade stream",
			path:     "/ws/trades",
			wantCode: http.StatusUnauthorized,
			wantErr:  "missing_authorization",
			adjust:   func(a *api) { a.auth.streamErr = service.ErrMissingAuthorization },
		},
		{
			name:     "an expired token on the trade stream",
			path:     "/ws/trades",
			token:    "whatever",
			wantCode: http.StatusUnauthorized,
			wantErr:  "token_expired",
			adjust:   func(a *api) { a.auth.streamErr = service.ErrTokenExpired },
		},
		{
			name:     "a token without orders:read on the trade stream",
			path:     "/ws/trades",
			token:    "whatever",
			scopes:   []string{model.ScopeAccountsRead},
			wantCode: http.StatusForbidden,
			wantErr:  "scope_missing",
		},
		{
			name:     "a suspended user with every scope",
			path:     "/ws/trades",
			token:    "whatever",
			wantCode: http.StatusForbidden,
			wantErr:  "user_suspended",
			adjust:   func(a *api) { a.users.me.Status = model.StatusSuspended },
		},
		{
			name:     "no token at all on the quote stream",
			path:     "/ws/quotes",
			wantCode: http.StatusUnauthorized,
			wantErr:  "missing_authorization",
			adjust:   func(a *api) { a.auth.streamErr = service.ErrMissingAuthorization },
		},
		{
			name:      "a hub with no slots left",
			path:      "/ws/quotes",
			token:     "whatever",
			wantCode:  http.StatusServiceUnavailable,
			wantErr:   "stream_limit",
			wantRetry: true,
			adjust: func(a *api) {
				limits := streamLimits()
				limits.MaxConnections = 0
				a.hub = stream.NewHub(limits)
			},
		},
		{
			name:      "every trade stream this user is allowed",
			path:      "/ws/trades",
			token:     "whatever",
			wantCode:  http.StatusTooManyRequests,
			wantErr:   "too_many_streams",
			wantRetry: true,
			adjust: func(a *api) {
				limits := streamLimits()
				limits.MaxTradesPerUser = 0
				a.hub = stream.NewHub(limits)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := streamAPI(t, streamLimits(), tc.scopes)
			if tc.adjust != nil {
				tc.adjust(a)
			}

			_, resp := dial(t, serveAPI(t, a), tc.path, tc.token)
			if resp == nil {
				t.Fatalf("the upgrade was accepted; want a refusal with code %q", tc.wantErr)
			}
			if resp.StatusCode != tc.wantCode {
				t.Errorf("status = %d, want %d", resp.StatusCode, tc.wantCode)
			}
			if got := responseBody(t, resp); got.Error.Code != tc.wantErr {
				t.Errorf("code = %q, want %q", got.Error.Code, tc.wantErr)
			}
			// The header is the whole difference between "this gateway is full" and
			// "you are not allowed to see this", for a client deciding what to do next.
			if retry := resp.Header.Get("Retry-After"); tc.wantRetry && retry != "1" {
				t.Errorf("Retry-After = %q, want 1 for a refusal this process caused", retry)
			} else if !tc.wantRetry && retry != "" {
				t.Errorf("Retry-After = %q, want none for a refusal about the caller", retry)
			}
		})
	}
}

// TestScopelessQuoteStream: a quote belongs to nobody, so the endpoint that answers
// about the market checks no scope at all — and still refuses an anonymous upgrade,
// because a broadcast with no token in front of it is a free firehose.
func TestScopelessQuoteStream(t *testing.T) {
	a := streamAPI(t, streamLimits(), []string{model.ScopeAccountsRead})
	conn := mustDial(t, serveAPI(t, a), "/ws/quotes", "whatever")
	if frame := readFrame(t, conn); frame["type"] != model.FrameQuoteSnapshot {
		t.Fatalf("frame = %v, want the snapshot the stream owes", frame)
	}
}

// TestPlainGETIsNotAnUpgrade: the route is registered as GET, so a GET reaches the
// handler. What it lacks is the upgrade itself, which is a refusal the caller can read
// rather than a socket that closes for reasons.
func TestPlainGETIsNotAnUpgrade(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	rec := a.do(t, http.MethodGet, "/ws/trades", "whatever", "", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}

	var body envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not the error envelope: %v (%s)", err, rec.Body.String())
	}
	if body.Error.Code != "websocket_upgrade_required" {
		t.Errorf("code = %q, want websocket_upgrade_required", body.Error.Code)
	}
	// A request that cannot become a stream never costs the ownership read.
	if a.accounts.ownedCalls != 0 {
		t.Errorf("the ownership read ran %d times for a request that is not an upgrade", a.accounts.ownedCalls)
	}
}

// TestTradeStreamShowsOnlyWhatYouOwn is the promise of the endpoint: the events of your
// accounts and nothing else, translated into this API's dialect on the way out.
func TestTradeStreamShowsOnlyWhatYouOwn(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	conn := mustDial(t, serveAPI(t, a), "/ws/trades", "whatever")

	now := time.Now()
	publish(t, a.hub, testTradesTopic,
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsAccount, CommandType: "PLACE_ORDER",
			Status: "OK", At: now, Data: placeOrderData,
		}.json(),
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsOtherAccount, CommandType: "PLACE_ORDER",
			Status: "OK", At: now, Data: placeOrderData,
		}.json(),
	)

	frame := readFrame(t, conn)
	if frame["type"] != model.FrameTradeEvent {
		t.Fatalf("frame = %v", frame)
	}
	for _, want := range []struct{ key, value string }{
		{"account_id", wsAccount},
		{"command_type", model.EventPlaceOrder},
		{"status", model.EventOK},
	} {
		if frame[want.key] != want.value {
			t.Errorf("%s = %v, want %q", want.key, frame[want.key], want.value)
		}
	}
	// The wire's idempotency key, the producer's provenance claim and the wire's
	// version field are all things this API does not send.
	for _, absent := range []string{"command_id", "source", "schema_version"} {
		if _, ok := frame[absent]; ok {
			t.Errorf("frame carries %q, which this API never sends", absent)
		}
	}

	data, ok := frame["data"].(map[string]any)
	if !ok {
		t.Fatalf("data is not an object: %v", frame["data"])
	}
	if data["side"] != "buy" {
		t.Errorf("side = %v, want %q", data["side"], "buy")
	}
	// Money arrives as the string it was produced as: a float would re-round it.
	if data["order_quote"] != "1.0850000000" {
		t.Errorf("order_quote = %v, want the literal string", data["order_quote"])
	}
	if data["amount"] != float64(10) {
		t.Errorf("amount = %v, want 10", data["amount"])
	}

	if !nothingArrives(t, conn) {
		t.Errorf("a second frame arrived: the stream showed an account the caller does not own")
	}
}

// TestRejectedEventExplainsItselfAndFailedOneDoesNot: a rejection is the reason a
// caller can act on, so its text is forwarded; a failure is another service's
// infrastructure, so the frame carries a fixed text and the real one goes to the logs.
func TestRejectedEventExplainsItselfAndFailedOneDoesNot(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	conn := mustDial(t, serveAPI(t, a), "/ws/trades", "whatever")

	now := time.Now()
	publish(t, a.hub, testTradesTopic,
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsAccount, CommandType: "CLOSE_ORDER",
			Status: "REJECTED", At: now, ErrorCode: "QUOTA_EXCEEDED", Text: "quota is not enough",
		}.json(),
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsAccount, CommandType: "PLACE_ORDER",
			Status: "FAILED", At: now, ErrorCode: "BROKER_UNAVAILABLE", Text: "pulsar dial failed",
		}.json(),
	)

	rejected := readFrame(t, conn)
	if rejected["status"] != model.EventRejected {
		t.Fatalf("first frame = %v", rejected)
	}
	if rejected["error"] != "quota is not enough" {
		t.Errorf("error = %v, want the trading service's own reason", rejected["error"])
	}
	if rejected["error_code"] != "quota_exceeded" {
		t.Errorf("error_code = %v, want this API's spelling", rejected["error_code"])
	}

	failed := readFrame(t, conn)
	if failed["status"] != model.EventFailed {
		t.Fatalf("second frame = %v", failed)
	}
	if failed["error"] != model.FailedEventText {
		t.Errorf("error = %v, want the fixed text %q", failed["error"], model.FailedEventText)
	}
	if failed["error_code"] != "broker_unavailable" {
		t.Errorf("error_code = %v, want this API's spelling", failed["error_code"])
	}
}

// TestAccountCommandIsNotStreamed: an account command has no order in it, and
// GET /accounts is already the answer about an account.
func TestAccountCommandIsNotStreamed(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	conn := mustDial(t, serveAPI(t, a), "/ws/trades", "whatever")

	publish(t, a.hub, testTradesTopic,
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsAccount, CommandType: "CREATE_ACCOUNT",
			Status: "OK", At: time.Now(),
		}.json(),
		wireEvent{
			CommandID: uuid.NewV7(), AccountID: wsAccount, CommandType: "PLACE_ORDER",
			Status: "MAYBE", At: time.Now(),
		}.json(),
	)

	if !nothingArrives(t, conn) {
		t.Errorf("the stream forwarded something that is not a trade event")
	}
}

// TestStreamEndsWithItsToken: a stream cannot outlive the grant that opened it, and
// saying so in a frame is what makes the caller's next move — refresh and reconnect —
// the obvious one rather than a mystery.
func TestStreamEndsWithItsToken(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	a.auth.streamExpiresAt = time.Now().Add(120 * time.Millisecond)
	conn := mustDial(t, serveAPI(t, a), "/ws/quotes", "whatever")

	if frame := readFrame(t, conn); frame["type"] != model.FrameQuoteSnapshot {
		t.Fatalf("first frame = %v, want a snapshot", frame)
	}

	status := readFrame(t, conn)
	if status["type"] != model.FrameStatus || status["reason"] != model.ReasonTokenExpired {
		t.Fatalf("status frame = %v", status)
	}
	if status["stream"] != model.StreamQuotes {
		t.Errorf("stream = %v, want %q", status["stream"], model.StreamQuotes)
	}

	ctx, cancel := context.WithTimeout(context.Background(), wsFrameTimeout)
	defer cancel()
	_, _, err := conn.Read(ctx)
	if code := websocket.CloseStatus(err); code != websocket.StatusNormalClosure {
		t.Errorf("close code = %d (err %v), want %d", code, err, websocket.StatusNormalClosure)
	}
}

// TestQuoteStreamBroadcastsEverythingAndStartsWithASnapshot: the snapshot is why a
// caller does not wait a whole batch interval to learn the current price, and every
// connection gets every batch because a quote belongs to nobody.
func TestQuoteStreamBroadcastsEverythingAndStartsWithASnapshot(t *testing.T) {
	limits := streamLimits()
	limits.QuoteMaxAge = time.Hour
	a := streamAPI(t, limits, nil)
	srv := serveAPI(t, a)

	first := mustDial(t, srv, "/ws/quotes", "whatever")
	second := mustDial(t, srv, "/ws/quotes", "other-token")

	publish(t, a.hub, testQuotesTopic, `{"timestamp":`+strconv.FormatInt(time.Now().UnixNano(), 10)+
		`,"quotes":[{"symbol":"EURUSD","ask":"1.0850000000","bid":1.0840},{"symbol":"bad","ask":"1","bid":"1"}]}`)

	for _, conn := range []*websocket.Conn{first, second} {
		snapshot := readFrame(t, conn)
		if snapshot["type"] != model.FrameQuoteSnapshot {
			t.Fatalf("first frame = %v, want a snapshot", snapshot)
		}
		if entries, ok := snapshot["quotes"].([]any); !ok || len(entries) != 0 {
			t.Errorf("the snapshot is not empty before any batch: %v", snapshot["quotes"])
		}

		batch := readFrame(t, conn)
		if batch["type"] != model.FrameQuoteBatch {
			t.Fatalf("second frame = %v, want a batch", batch)
		}
		quotes, ok := batch["quotes"].([]any)
		if !ok || len(quotes) != 1 {
			t.Fatalf("quotes = %v, want only the symbol that is a symbol", batch["quotes"])
		}
		q := quotes[0].(map[string]any)
		if q["symbol"] != "EURUSD" || q["ask"] != "1.0850000000" || q["bid"] != "1.0840" {
			t.Errorf("quote = %v, want the literals as written, with a number re-emitted as a string", q)
		}
	}
}

// TestQuoteStreamIgnoresWhatYouSend: both streams are one-way, so an inbound frame is a
// misunderstanding rather than a request, and it must not disturb the stream.
func TestQuoteStreamIgnoresWhatYouSend(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	conn := mustDial(t, serveAPI(t, a), "/ws/quotes", "whatever")

	ctx, cancel := context.WithTimeout(context.Background(), wsFrameTimeout)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"want":"everything"}`)); err != nil {
		t.Fatalf("write: %v", err)
	}

	if frame := readFrame(t, conn); frame["type"] != model.FrameQuoteSnapshot {
		t.Fatalf("frame = %v, want the snapshot the stream owes", frame)
	}
}

// TestStreamSlotIsGivenBack: a connection that ends must free its slot, or a gateway
// would fill up on clients that left.
func TestStreamSlotIsGivenBack(t *testing.T) {
	limits := streamLimits()
	limits.MaxConnections = 1
	a := streamAPI(t, limits, nil)
	srv := serveAPI(t, a)

	conn := mustDial(t, srv, "/ws/trades", "whatever")
	if trades, quotes := a.hub.Counts(); trades != 1 || quotes != 0 {
		t.Errorf("hub counts = %d trades, %d quotes; want 1, 0", trades, quotes)
	}

	if err := conn.Close(websocket.StatusNormalClosure, "done"); err != nil {
		t.Fatalf("close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	trades, quotes := a.hub.Counts()
	for time.Now().Before(deadline) && (trades != 0 || quotes != 0) {
		time.Sleep(10 * time.Millisecond)
		trades, quotes = a.hub.Counts()
	}
	if trades != 0 || quotes != 0 {
		t.Errorf("after the client left, hub counts = %d, %d; want 0, 0", trades, quotes)
	}

	if _, resp := dial(t, srv, "/ws/trades", "whatever"); resp != nil {
		t.Errorf("the slot was not given back: %d", resp.StatusCode)
	}
}

type onUpgrade struct {
	http.ResponseWriter
	before func()
}

func (w onUpgrade) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.before()
	return w.ResponseWriter.(http.Hijacker).Hijack()
}
func TestQuoteOpeningSnapshotPrecedesAQueuedFrame(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil)
	router := a.router()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		router.ServeHTTP(onUpgrade{w, func() { a.hub.Pause(model.StreamQuotes) }}, r)
	}))
	t.Cleanup(srv.Close)
	c := mustDial(t, srv, "/ws/quotes", "valid")
	if got := readFrame(t, c)["type"]; got != model.FrameQuoteSnapshot {
		t.Fatalf("first frame = %v", got)
	}
	if got := readFrame(t, c)["reason"]; got != model.ReasonStreamPaused {
		t.Fatalf("second frame = %v", got)
	}
}
