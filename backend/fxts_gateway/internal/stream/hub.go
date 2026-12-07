// Package stream is the fan-out behind the two live endpoints: who is connected,
// what each connection may be shown, and the two bounded buffers the streams need.
//
// It knows nothing about websockets. A connection is registered here as a queue of
// encoded frames plus a channel that says this process is leaving; the HTTP layer
// owns the socket, the pings and the close codes. That split is also what makes the
// fan-out testable without a network: a test hands it the Jobs a broker would have
// handed it.
//
// Decoding what those Jobs carry is fxts_common's contract (fxts_common/wire) and
// internal/model, which turns a contract message into this API's dialect. The
// transport is fxts_common/broker, chosen in cmd/server, and the quote buffer is
// fxts_common/quote.Cache — the same last-wins merge fxts_trading uses, with this
// service's freshness window applied on top of it (docs/fxts_common/MESSAGES.md).
//
// Nothing here is a source of truth. The snapshot and the duplicate ring are
// broadcast buffers — they hold nobody's state, answer nothing about an account,
// and are allowed to be wrong about the market for as long as the next batch takes
// to arrive (docs/adr/fxts_gateway/0008).
package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fxts_gateway/internal/metrics"
	"fxts_gateway/internal/model"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// The two refusals a connection can be given at the moment it asks to register.
// They are limits and a shutdown, not failures of the broker or of trading, so the
// HTTP layer answers each with its own status.
var (
	ErrLimit        = errors.New("stream: this gateway has no stream slots left")
	ErrUserLimit    = errors.New("stream: this user already has every stream this gateway allows")
	ErrShuttingDown = errors.New("stream: this gateway is shutting down")
)

// dedupeSlots is how many events the duplicate ring remembers, each keyed on its
// command id and its outcome. It is not a ledger: it is long enough to cover the burst
// a broker redelivers after a restart and short enough that forgetting is the normal
// state (docs/adr/fxts_gateway/0008).
const dedupeSlots = 256

// Limits are the hub's bounds, from config.
type Limits struct {
	MaxConnections   int
	MaxTradesPerUser int
	SendQueueMax     int
	QuoteMaxAge      time.Duration
	QuoteMaxSkew     time.Duration
}

// Hub tracks open connections and hands each message to the ones that may see it.
// Every method is safe for concurrent use: the broker's reader goroutine, the
// shutdown path and many connection loops touch it at once.
type Hub struct {
	limits Limits

	mu           sync.Mutex
	wg           sync.WaitGroup
	shutting     bool
	trades       map[string][]*Conn // account id -> the connections that own it
	quotes       []*Conn
	tradeConns   map[*Conn]struct{} // all trade sockets, including those with no accounts
	tradesByUser map[uuid.UUID]int
	total        int
	seen         *idRing
	// snapshot is the most recent quote per symbol. The merge rule is the shared
	// cache's; deciding which of those symbols a caller may be shown is this
	// service's, which is why QuoteMaxAge is applied here and not inside the cache.
	snapshot *quote.Cache
	paused   map[string]bool
}

func NewHub(l Limits) *Hub {
	return &Hub{
		limits:       l,
		trades:       map[string][]*Conn{},
		tradeConns:   map[*Conn]struct{}{},
		tradesByUser: map[uuid.UUID]int{},
		seen:         newIDRing(dedupeSlots),
		snapshot:     quote.NewCache(),
		paused:       map[string]bool{},
	}
}

// OpenTrades registers a trade stream for the account ids the caller owned when
// its upgrade happened. The set is a snapshot on purpose: nothing can unbind an
// account today, so it cannot go stale while the connection lives, and reading it
// once is what keeps a busy topic from costing a database lookup per event.
func (h *Hub) OpenTrades(userID uuid.UUID, accountIDs []string) (*Conn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.shutting {
		metrics.StreamReject(metrics.ReasonShuttingDown)
		return nil, ErrShuttingDown
	}
	if h.total >= h.limits.MaxConnections {
		metrics.StreamReject(metrics.ReasonSlotsFull)
		return nil, ErrLimit
	}
	if h.tradesByUser[userID] >= h.limits.MaxTradesPerUser {
		metrics.StreamReject(metrics.ReasonTradesPerUser)
		return nil, ErrUserLimit
	}

	c := newConn(userID, model.StreamTrades, accountIDs, h.limits.SendQueueMax)
	for _, id := range accountIDs {
		h.trades[id] = append(h.trades[id], c)
	}
	h.tradeConns[c] = struct{}{}
	h.tradesByUser[userID]++
	h.total++
	h.wg.Add(1)
	h.sendPausedLocked(c)
	return c, nil
}

// OpenQuotes registers a quote stream. Every connection gets every batch: a quote
// belongs to nobody, so there is nothing to filter on beyond the fact that somebody
// is asking.
func (h *Hub) OpenQuotes(userID uuid.UUID) (*Conn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.openQuotesLocked(userID)
}

// OpenQuoteSnapshot captures the opening view while registering for live fan-out.
// The caller writes it directly, outside the lossy queue.
func (h *Hub) OpenQuoteSnapshot(userID uuid.UUID) (*Conn, model.SnapshotFrame, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, err := h.openQuotesLocked(userID)
	if err != nil {
		return nil, model.SnapshotFrame{}, err
	}
	return c, h.Snapshot(time.Now()), nil
}

func (h *Hub) openQuotesLocked(userID uuid.UUID) (*Conn, error) {
	if h.shutting {
		metrics.StreamReject(metrics.ReasonShuttingDown)
		return nil, ErrShuttingDown
	}
	if h.total >= h.limits.MaxConnections {
		metrics.StreamReject(metrics.ReasonSlotsFull)
		return nil, ErrLimit
	}

	c := newConn(userID, model.StreamQuotes, nil, h.limits.SendQueueMax)
	h.quotes = append(h.quotes, c)
	h.total++
	h.wg.Add(1)
	h.sendPausedLocked(c)
	return c, nil
}

// A connection opened during an outage needs the current status too.
func (h *Hub) sendPausedLocked(c *Conn) {
	if h.paused[c.stream] {
		h.send(c, model.StatusFrame{Type: model.FrameStatus, Reason: model.ReasonStreamPaused, Stream: c.stream})
	}
}

// Close removes a connection from the fan-out. It is what the connection's own loop
// calls when it ends, and it does not signal the connection: by then the loop is
// already gone.
func (h *Hub) Close(c *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !c.removed.CompareAndSwap(false, true) {
		return
	}
	if c.stream == model.StreamTrades {
		delete(h.tradeConns, c)
		for id := range c.accounts {
			kept := h.trades[id][:0]
			for _, other := range h.trades[id] {
				if other != c {
					kept = append(kept, other)
				}
			}
			if len(kept) == 0 {
				delete(h.trades, id)
			} else {
				h.trades[id] = kept
			}
		}
		if h.tradesByUser[c.userID] > 0 {
			h.tradesByUser[c.userID]--
		}
	} else {
		kept := h.quotes[:0]
		for _, other := range h.quotes {
			if other != c {
				kept = append(kept, other)
			}
		}
		h.quotes = kept
	}
	h.total--
	h.wg.Done()
}

// Counts reports how many streams are open on each endpoint, for the log line at a
// connection's end and for the shutdown message.
func (h *Hub) Counts() (trades, quotes int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.countsLocked()
}

// countsLocked is Counts, for a caller that already holds the lock.
func (h *Hub) countsLocked() (trades, quotes int) {
	return h.total - len(h.quotes), len(h.quotes)
}

// ObserveMetrics refreshes the gauges nothing else reports: how many streams are
// open, how much of the slot ceiling is used, how many symbols the market buffer
// holds and how stale the oldest of them is. A feed that stopped shows in the age
// before anything else, because a gateway with a stalled consumer keeps serving its
// open sockets and says nothing about it.
func (h *Hub) ObserveMetrics(now time.Time) {
	h.mu.Lock()
	trades, quotes := h.countsLocked()
	slots, max := h.total, h.limits.MaxConnections
	h.mu.Unlock()

	metrics.Streams(trades, quotes, slots, max)
	metrics.Feed(h.snapshot.Held(), h.snapshot.OldestAge(now))
}

// Shutdown ends every open stream and waits for their loops to finish, bounded by
// ctx. The connection's loop is what sends the close frame, so this is how SIGTERM
// becomes "every socket is told we are leaving" inside the drain window rather
// than a process that vanishes mid-stream (docs/adr/fxts_gateway/0008).
//
// A connection that will not finish writing is left to the drain's deadline: the
// write deadline is what ends it, and waiting forever on a dead socket would extend
// a shutdown past the window the deployment allows.
func (h *Hub) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	h.shutting = true
	conns := h.streamConnsLocked(model.StreamTrades)
	trades := len(conns)
	conns = append(conns, h.quotes...)
	quotes := len(h.quotes)
	h.mu.Unlock()

	for _, c := range conns {
		c.closeOnce()
	}
	logger.L.Info("stream: ending open streams", "trades", trades, "quotes", quotes)

	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		logger.L.Warn("stream: drain window closed with streams still open",
			"error", ctx.Err().Error())
		return ctx.Err()
	}
}

// Pause tells every connection on one stream that its topic has stopped being read.
// It is said once per outage, not once per retry: a client that is told on every
// backoff attempt learns nothing it did not already know and reads a status frame as
// noise.
func (h *Hub) Pause(name string) {
	h.mu.Lock()
	if h.paused[name] {
		h.mu.Unlock()
		return
	}
	h.paused[name] = true
	conns := h.streamConnsLocked(name)
	h.mu.Unlock()

	for _, c := range conns {
		h.send(c, model.StatusFrame{Type: model.FrameStatus, Reason: model.ReasonStreamPaused, Stream: name})
	}
}

// Resume undoes Pause, and only says so if this process ever said Pause: a stream
// that was never interrupted has nothing to announce.
func (h *Hub) Resume(name string) {
	h.mu.Lock()
	if !h.paused[name] {
		h.mu.Unlock()
		return
	}
	delete(h.paused, name)
	conns := h.streamConnsLocked(name)
	h.mu.Unlock()

	for _, c := range conns {
		h.send(c, model.StatusFrame{Type: model.FrameStatus, Reason: model.ReasonStreamResumed, Stream: name})
	}
}

// Trades is the broker.Handler for the trade topic: decode, drop what this edge
// refuses, and hand the rest to the connections that own the account. It never
// blocks on a connection, so a client that stopped reading costs it a dropped frame
// and nothing else.
func (h *Hub) Trades(ctx context.Context, job broker.Job) error {
	defer commit(job)

	if ctx.Err() != nil {
		return ctx.Err()
	}
	metrics.Receive(job.Topic, len(job.Msgs))

	for _, msg := range job.Msgs {
		event, err := model.ParseTradeEvent(msg.Value)
		if err != nil {
			// Undecodable, not a trade, or names no account: this is trading's
			// dead-letter path or a producer nobody deployed, and either way it is a
			// counted log line rather than a reason to stop streaming. It is
			// committed anyway, because retrying it forever would hold the topic behind
			// a message no decode will ever accept.
			metrics.Refuse(job.Topic)
			logger.L.Warn("stream: cannot use a trade message",
				"topic", job.Topic, "error", err.Error())
			continue
		}
		if event.Status == model.EventFailed {
			// Trading's own text is another service's infrastructure error. It
			// belongs in these logs, where an operator can read it, and not in a frame
			// a caller cannot act on.
			logger.L.Warn("stream: trade event failed",
				"topic", job.Topic, "account_id", event.AccountID,
				"command_id", event.CommandID.String(), "error_code", event.ErrorCode,
				"error", event.Detail)
		}
		if h.seenAlready(event.CommandID, event.Status) {
			metrics.DuplicateEvent()
			logger.L.Debug("stream: quieting a duplicate trade event",
				"command_id", event.CommandID.String(), "status", event.Status)
			continue
		}

		h.mu.Lock()
		conns := append([]*Conn{}, h.trades[event.AccountID]...)
		h.mu.Unlock()

		frame := event.Frame()
		for _, c := range conns {
			h.send(c, frame)
		}
	}
	return nil
}

// Quotes is the broker.Handler for the quote topic. A batch this process refuses to
// trust — stamped further ahead than the skew window — is not broadcast either:
// sending a price this process will not hold in its snapshot would tell a caller
// about a market the next batch contradicts.
func (h *Hub) Quotes(ctx context.Context, job broker.Job) error {
	defer commit(job)

	if ctx.Err() != nil {
		return ctx.Err()
	}
	metrics.Receive(job.Topic, len(job.Msgs))

	now := time.Now()
	for _, msg := range job.Msgs {
		batch, err := wire.ParseQuoteBatch(msg.Value)
		if err != nil {
			metrics.Refuse(job.Topic)
			logger.L.Warn("stream: cannot use a quote message",
				"topic", job.Topic, "error", err.Error())
			continue
		}
		if batch.Timestamp > now.Add(h.limits.QuoteMaxSkew).UnixNano() {
			logger.L.Warn("stream: quote batch is stamped in the future",
				"topic", job.Topic, "timestamp", formatStamp(batch.Timestamp),
				"skew", h.limits.QuoteMaxSkew)
			metrics.Refuse(job.Topic)
			continue
		}
		// The shared cache refuses anything from beyond the skew window too, so
		// nothing is buffered that this handler would have refused. Applied counts
		// the symbols the cache kept, which is not the frame's business: a batch whose
		// prices are all older than what is held is still the producer saying the
		// market has not moved, and a connection that is open gets told.
		h.snapshot.Apply(batch, h.limits.QuoteMaxSkew, now)

		frame := model.BatchFrame(model.DistinctBatch(batch))
		h.mu.Lock()
		conns := append([]*Conn{}, h.quotes...)
		h.mu.Unlock()
		for _, c := range conns {
			h.send(c, frame)
		}
	}
	return nil
}

// Snapshot answers what this process has seen for each symbol, and only the ones
// younger than the freshness window: a connection that opens during an outage gets
// the symbols the next batch will price rather than a week of stale prices it might
// mistake for the current market. GET /quotes answers the same frame's entries, so
// the page that polls and the stream that opens cannot disagree about a price
// (docs/adr/fxts_gateway/0018).
func (h *Hub) Snapshot(now time.Time) model.SnapshotFrame {
	entries := h.snapshot.Entries()
	fresh := make([]model.SnapshotEntry, 0, len(entries))
	for _, q := range entries {
		if now.Sub(time.Unix(0, q.Timestamp).UTC()) > h.limits.QuoteMaxAge {
			continue
		}
		fresh = append(fresh, model.SnapshotEntryOf(q))
	}
	// The buffer is a map, so the cache's order is not the caller's. A snapshot whose
	// symbols moved between two answers would be a diff a client cannot read, so they
	// are sorted by symbol — the same order fxts_trading publishes a batch in.
	slices.SortFunc(fresh, func(a, b model.SnapshotEntry) int {
		return strings.Compare(a.Symbol, b.Symbol)
	})
	return model.SnapshotFrame{Type: model.FrameQuoteSnapshot, Quotes: fresh}
}

// Seen reports whether this process has already forwarded exactly that event, and
// records it if it has not.
//
// The key is the id and its outcome together, which is what "exact duplicate" means
// here: a broker redelivering a message replays the same id with the same status,
// while a command that failed and then succeeded (docs/fxts_common/MESSAGES.md)
// carries one id and two truths. Quieting the second would hide the outcome a caller
// is waiting for, which is the one failure this buffer must never have.
//
// An id can no longer be missing: the contract refuses an event whose command_id is
// zero (fxts_common/wire/events.go), so every event this reaches is dedupable.
func (h *Hub) seenAlready(commandID uuid.UUID, status string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.seen.seenOnce(commandID.String() + "\x00" + status)
}

// send encodes a frame and puts it in the connection's queue. It never waits: the
// queue is bounded, and the oldest frame is what gets dropped when it is full, so
// the freshest thing is always what a slow client has waiting for it.
func (h *Hub) send(c *Conn, frame any) {
	data, err := json.Marshal(frame)
	if err != nil {
		logger.L.Error("stream: cannot encode a frame", "error", err.Error())
		return
	}
	metrics.DropFrames(c.stream, c.enqueue(data))
}

// Send hands a frame to one connection without waiting for it. The HTTP layer uses
// it for the snapshot a connection gets the moment it opens; everything else arrives
// through a broker handler.
func (h *Hub) Send(c *Conn, frame any) { h.send(c, frame) }

// streamConnsLocked returns the connections on one stream. Callers send outside the
// lock.
func (h *Hub) streamConnsLocked(name string) []*Conn {
	if name == model.StreamQuotes {
		return append([]*Conn{}, h.quotes...)
	}
	out := make([]*Conn, 0, len(h.tradeConns))
	for c := range h.tradeConns {
		out = append(out, c)
	}
	return out
}

// commit acknowledges a Job, once, after the handler has fanned it out, and reports a
// failed acknowledgment rather than retrying it: on Pulsar the broker redelivers, and a
// message that was already fanned out is worth seeing twice rather than never. That the
// hub commits at all is docs/adr/fxts_gateway/0015.
func commit(job broker.Job) {
	if job.Commit == nil {
		return
	}
	if err := job.Commit(); err != nil {
		logger.L.Warn("stream: cannot acknowledge a message", "topic", job.Topic, "error", err.Error())
	}
}

// formatStamp renders the contract's nanosecond stamp the way these logs print a
// time, so a warn line about a future batch names a time an operator can read.
func formatStamp(ns int64) string {
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

// idRing is the bounded record of events recently forwarded, keyed on the command id
// and its outcome. Forgetting an event means a later duplicate of it is forwarded
// again, which is the honest failure of a buffer rather than a ledger: duplicates on
// one command_id carry identical numbers (docs/adr/fxts_gateway/0008).
type idRing struct {
	slots []string
	next  int
	index map[string]struct{}
}

func newIDRing(n int) *idRing {
	if n < 1 {
		n = 1
	}
	return &idRing{slots: make([]string, n), index: map[string]struct{}{}}
}

func (r *idRing) seenOnce(id string) bool {
	if _, ok := r.index[id]; ok {
		return true
	}
	evicted := r.slots[r.next]
	if evicted != "" {
		delete(r.index, evicted)
	}
	r.slots[r.next] = id
	r.index[id] = struct{}{}
	r.next = (r.next + 1) % len(r.slots)
	return false
}
